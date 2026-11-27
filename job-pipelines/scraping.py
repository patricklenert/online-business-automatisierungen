import os
import asyncio
from typing import List
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode, LLMConfig
from crawl4ai.extraction_strategy import LLMExtractionStrategy
import json
import wmill
from pydantic import BaseModel

class News(BaseModel):
    url: str
    titel: str
    beschreibung: str
    verfahrensart: str
    abgabefrist: str


async def get_news() -> List[News]:
    llm_strategy = LLMExtractionStrategy(
        llm_config=LLMConfig(
            provider="openai/gpt-4o",
            api_token=wmill.get_resource("u/patricklenert/openai").get("api_key"),
            max_tokens=800,
        ),
        schema=News.model_json_schema(),
        extraction_type="schema",
        instruction="Extrahiere alle News und deren Informationen",
        chunk_token_threshold=1000,
        overlap_rate=0.0,
        apply_chunking=True,
        input_format="markdown",
        extra_args={}
    )

    async with AsyncWebCrawler(config=BrowserConfig(headless=True)) as crawler:
        result = await crawler.arun(
            url="https://www.sachsen-vergabe.de/NetServer/PublicationSearchControllerServlet?function=SearchPublications&Category=InvitationToTender&Gesetzesgrundlage=All&Start=0&thContext=publications",
            config=CrawlerRunConfig(extraction_strategy=llm_strategy, cache_mode=CacheMode.BYPASS)
        )

        if not result.success:
            print("Error:", result.error_message)
            return []
            
        data = json.loads(result.extracted_content) if isinstance(result.extracted_content, str) else result.extracted_content
        
        try:
            return [News.model_validate(item) for item in data] if isinstance(data, list) else [News.model_validate(data)]
        except Exception as e:
            print(f"Validation error: {e}")
            return []

def main() -> List[News]:
    news = asyncio.run(get_news())
    return news