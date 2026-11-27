import assemblyai as aai
import yt_dlp
import os
import wmill


def transcribe_youtube_video(youtube_url, api_key):
    """
    Transcribe a YouTube video using AssemblyAI's API and yt-dlp

    Parameters:
        youtube_url (str): URL of the YouTube video
        api_key (str): Your AssemblyAI API key

    Returns:
        str: The transcription text
    """
    # Configure AssemblyAI client
    aai.settings.api_key = api_key

    # Configure yt-dlp
    ydl_opts = {
        "format": "bestaudio/best",
        "postprocessors": [
            {
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }
        ],
        "outtmpl": "temp_audio.%(ext)s",
        "quiet": True,
    }

    try:
        print("Downloading audio...")
        # Download audio using yt-dlp
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            ydl.download([youtube_url])

        print("Audio downloaded successfully")

        # Create transcriber instance
        transcriber = aai.Transcriber()

        # Start transcription
        print("Starting transcription...")
        transcript = transcriber.transcribe("temp_audio.mp3")

        # Clean up temporary file
        os.remove("temp_audio.mp3")
        print("Temporary audio file removed")

        if transcript.status == "completed":
            return transcript.text
        else:
            return f"Transcription failed with status: {transcript.status}"

    except Exception as e:
        if os.path.exists("temp_audio.mp3"):
            os.remove("temp_audio.mp3")
        return f"Error occurred: {str(e)}"


def main():
    ASSEMBLYAI_API_KEY = wmill.get_resource("u/patricklenert/assemblyai").get("token")

    # Replace with your YouTube URL
    youtube_url = "https://inv.nadeko.net/watch?v=KAkONrl5XtU"

    transcript = transcribe_youtube_video(youtube_url, ASSEMBLYAI_API_KEY)
    print(transcript)
