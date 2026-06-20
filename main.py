import os
import asyncio
from dotenv import load_dotenv
from stagehand import AsyncStagehand

load_dotenv()

SURVEY_URL = os.environ.get("SURVEY_URL", "")


async def _stream_to_result(stream, label: str):
    result_payload = None
    async for event in stream:
        if event.type == "log":
            print(f"  [{label}] {event.data.message}")
            continue
        status = event.data.status
        print(f"  [{label}] status={status}")
        if status == "finished":
            result_payload = event.data.result
        elif status == "error":
            error = event.data.error or "unknown error"
            raise RuntimeError(f"{label} error: {error}")
    return result_payload


async def main() -> None:
    if not SURVEY_URL:
        raise ValueError("Set the SURVEY_URL environment variable to the survey you want to fill out.")

    model_api_key = os.environ.get("MODEL_API_KEY") or os.environ.get("ANTHROPIC_API_KEY")
    if not model_api_key:
        raise ValueError("Set MODEL_API_KEY or ANTHROPIC_API_KEY to your Anthropic API key.")

    async with AsyncStagehand(
        browserbase_api_key=os.environ["BROWSERBASE_API_KEY"],
        model_api_key=model_api_key,
    ) as client:
        session = await client.sessions.start(
            model_name="anthropic/claude-sonnet-4-6",
        )
        print(f"Session recording URL: https://browserbase.com/sessions/{session.id}")

        try:
            print(f"Navigating to: {SURVEY_URL}")
            await session.navigate(url=SURVEY_URL)

            print("Running survey agent...")
            execute_stream = await session.execute(
                execute_options={
                    "instruction": (
                        "Fill out this survey completely and submit it. "
                        "Read each question carefully and provide thoughtful, realistic answers. "
                        "For multiple choice or radio button questions, select the most appropriate option. "
                        "For text fields, write a concise, relevant response. "
                        "For dropdowns, choose a reasonable value. "
                        "Navigate through all pages of the survey until you reach a confirmation or thank-you page."
                    ),
                    "max_steps": 50,
                },
                agent_config={
                    "model": {
                        "model_name": "anthropic/claude-opus-4-8",
                        "api_key": model_api_key,
                    },
                    "cua": False,
                },
                stream_response=True,
                x_stream_response="true",
                timeout=600.0,
            )

            result = await _stream_to_result(execute_stream, "agent")

            if isinstance(result, dict):
                print(f"\nCompleted: {result.get('message', '')}")
                print(f"Success: {result.get('success')}")
                actions = result.get("actions") or []
                print(f"Actions taken: {len(actions)}")
            else:
                print(f"\nResult: {result}")

        finally:
            await session.end()
            print("Session ended.")


if __name__ == "__main__":
    asyncio.run(main())