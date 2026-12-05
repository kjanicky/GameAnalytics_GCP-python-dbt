import logging
import os
from typing import Any, Iterable, Iterator

import time
import dlt
from dlt.sources import DltResource
from dotenv import load_dotenv, find_dotenv
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

load_dotenv(find_dotenv())

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def create_http_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({
        "User-Agent": "GameAnalyticsPipeline/1.0",
        "Accept": "application/json",
    })
    retry_strategy = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

@dlt.source
def rawg_source(api_key: str | None = None) -> Iterable[DltResource]:
    resolved_key = api_key or os.getenv("SOURCES__API_KEY")
    if not resolved_key:
        raise ValueError("No API key in .env file")

    session = create_http_session()
    games = rawg_games_resource(api_key=resolved_key, session=session)
    details = games | rawg_game_details(api_key=resolved_key, session=session)

    return [
        games,
        details,
        rawg_games_genres(api_key=resolved_key, session=session),
    ]

@dlt.resource(name="rawg_games_genres", write_disposition="replace",primary_key="id", max_table_nesting=1)
def rawg_games_genres(api_key: str, session: requests.Session,) -> Iterator[dict[str,Any]]:
    response = session.get("https://api.rawg.io/api/genres",
                            params={"key": api_key},
                            timeout=15)
    response.raise_for_status()
    yield response.json().get("results", [])

@dlt.resource(name="rawg_games", write_disposition="merge",primary_key="id", max_table_nesting=1)
def rawg_games_resource(api_key: str, session: requests.Session,) -> Iterator[dict[str,Any]]:
    for page in range(1,3):
        response = session.get("https://api.rawg.io/api/games",
                                params={"key":api_key, "page": page, "page_size": 40},
                                timeout=15)
        response.raise_for_status()
        results = response.json().get("results",[])

        if not results:
            break
        yield results

@dlt.transformer(name="rawg_game_details", write_disposition="merge",primary_key="id")
def rawg_game_details(games_batch: list[dict[str, Any]],api_key: str,session: requests.Session,) -> Iterator[dict[str, Any]]:
    for idx, game in enumerate(games_batch, start=1):
        game_id = game["id"]
        try:
            response = session.get(
                f"https://api.rawg.io/api/games/{game_id}",
                params={"key": api_key},
                timeout=15,
            )
            response.raise_for_status()
            yield response.json()
        except requests.exceptions.HTTPError as e:
            status_code = e.response.status_code if e.response is not None else None
            if status_code in (401, 403):
                logger.error("RAWG authentication error. Aborting pipeline.")
                raise
            logger.warning(f"Skipping game_id={game_id} due to HTTP {status_code}: {e}")
        except requests.exceptions.RequestException as e:
            logger.warning(f"Network error for game_id={game_id}: {e}")
        if idx % 20 == 0:
            logger.info(f"Processed {idx}/{len(games_batch)} game details in current batch...")

@dlt.source
def cheapshark_source() -> Iterable[DltResource]:
    session = create_http_session()
    return [
        cheapshark_stores(session=session),
        cheapshark_deals(session=session),
    ]

@dlt.resource(name="cheapshark_stores", write_disposition="replace")
def cheapshark_stores(session: requests.Session) -> Iterator[list[dict[str, Any]]]:
    response = session.get("https://www.cheapshark.com/api/1.0/stores", timeout=15)
    response.raise_for_status()
    yield response.json()

@dlt.resource(
    name="cheapshark_deals",
    write_disposition="append",
    primary_key="dealID",
)
def cheapshark_deals(session: requests.Session, max_pages: int = 10) -> Iterator[list[dict[str, Any]]]:
    page_number = 0
    while page_number < max_pages:
        logger.info(f"Fetching CheapShark deals page {page_number}...")
        response = session.get(
            "https://www.cheapshark.com/api/1.0/deals",
            params={"pageNumber": page_number, "pageSize": 60},
            timeout=15,
        )
        response.raise_for_status()
        deals = response.json()

        if not deals:
            break

        yield deals
        page_number += 1
        time.sleep(1.5)

def run() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="api_to_cloud_pipeline",
        destination="bigquery",
        dataset_name="raw",
    )

    logger.info("Starting ingestion pipeline...")
    load_info = pipeline.run([cheapshark_source(), rawg_source()])
    logger.info(f"Pipeline finished:\n{load_info}")


if __name__ == "__main__":
    run()