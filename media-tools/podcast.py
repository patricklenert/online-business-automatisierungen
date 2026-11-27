import feedparser
import assemblyai as aai
import time
import wmill
from anthropic import Anthropic


def fetch_latest_episode(feed_url):
    feed = feedparser.parse(feed_url)
    if feed.entries:
        latest_episode = feed.entries[0]
        audio_url = latest_episode.enclosures[0]["href"]
        episode_title = latest_episode.title
        return audio_url, episode_title
    else:
        raise Exception("No episodes found in the feed.")


def upload_audio_to_assemblyai(api_key, audio_url):
    aai.settings.api_key = api_key
    config = aai.TranscriptionConfig(
        speech_model=aai.SpeechModel.best,
        language_detection=True,
        summarization=True,
        summary_model=aai.SummarizationModel.conversational,
        summary_type=aai.SummarizationType.bullets_verbose,
        punctuate=True,
        format_text=True,
        speaker_labels=True,
        speakers_expected=2,
    )

    transcriber = aai.Transcriber(config=config)
    transcript = transcriber.transcribe(audio_url)
    return transcript


def get_transcription_and_summary(transcript):
    while transcript.status != aai.TranscriptStatus.completed:
        if transcript.status == aai.TranscriptStatus.error:
            raise Exception(f"Transcription failed: {transcript.error}")
        print("Transcription in progress...")
        time.sleep(10)
        transcript.reload()

    # Use Claude 3.5 Sonnet API for summarization
    summary_text = summarize_with_claude(transcript.text)
    return transcript.text, summary_text


def summarize_with_claude(text):
    claude_resource = wmill.get_resource("u/patricklenert/claude")
    claude_token = claude_resource.get("token")
    client = Anthropic(api_key=claude_token)

    # Directly call the Claude API
    response = client.messages.create(
        model="claude-3-5-sonnet-latest",
        max_tokens=4000,
        system="You are an expert analyst focused on creating comprehensive summaries. Always provide both a brief overview and detailed bullet points.",
        messages=[
            {
                "role": "user",
                "content": f"""Bitte analysiere diesen Text und liefere:
1. Eine kurze Übersichtszusammenfassung (2-3 Absätze)
2. Detaillierte Aufzählungspunkte, die alle wichtigen Informationen abdecken

Zu analysierender Text: {text}""",
            }
        ],
    )

    return response.content[0].text


def main(rss_feed_url: str):
    ASSEMBLYAI_API_KEY = wmill.get_resource("u/patricklenert/assemblyai").get("token")
    try:
        audio_url, title = fetch_latest_episode(rss_feed_url)

        transcript = upload_audio_to_assemblyai(ASSEMBLYAI_API_KEY, audio_url)
        transcript_text, summary_text = get_transcription_and_summary(transcript)

        return summary_text
    except Exception as e:
        print(f"Error: {e}")
