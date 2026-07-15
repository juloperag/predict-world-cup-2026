# api_scraper.py
"""
FBref Match Scraper API for the World-Cup-Predict project.
Uses Scrapling (StealthyFetcher) combining 'solve_cloudflare' with a 
custom page action (async polling) to extract the live DOM directly, 
bypassing Cloudflare's blank transition pages and redirect states.
"""

import logging

from fastapi import FastAPI, HTTPException
from scrapling.fetchers import StealthyFetcher
from playwright.async_api import Page

# Logging configuration
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("fbref_scraper")

app = FastAPI(title="FBref Scraper API", version="1.0")


@app.get("/scrape/{match_id}")
async def scrape_match(match_id: str):
    target_url = f"https://fbref.com/en/matches/{match_id}/"
    
    # Shared dictionary to store the HTML directly from the live Playwright browser session
    shared_result = {"live_html": ""}

    async def wait_for_real_content(page: Page, max_seconds: int = 40):
        """
        Monitors the browser DOM second by second. If real FBref content is detected,
        it immediately grabs the HTML source before Scrapling finalizes the session.
        """
        for attempt in range(max_seconds):
            try:
                html_snapshot = await page.content()
            except Exception:
                html_snapshot = ""

            # Check for the presence of FBref's core match container and size threshold
            is_real_content = len(html_snapshot) > 5000 and "scorebox" in html_snapshot
            is_challenge_resolved = "Just a moment" not in html_snapshot and "cf-turnstile" not in html_snapshot

            if is_real_content and is_challenge_resolved:
                logger.info(f"Real FBref content detected successfully after {attempt}s of polling.")
                # Direct extraction: Bypass any wrapper library limitations by saving the live DOM
                shared_result["live_html"] = html_snapshot
                return

            await page.wait_for_timeout(1000)

        logger.warning(f"Polling budget of {max_seconds}s exhausted. Capturing fallback state.")
        try:
            shared_result["live_html"] = await page.content()
        except Exception:
            pass


    try:
        # Native asynchronous stealth fetch execution
        page = await StealthyFetcher.async_fetch(
            target_url,
            headless=True,
            solve_cloudflare=True,
            network_idle=True,
            humanize=True,
            timeout=90000,  # Extended grace period to accommodate inner polling loop
            os_randomize=True,
            page_action=wait_for_real_content,
        )

        if page.status == 403:
            raise HTTPException(status_code=403, detail="Cloudflare denied access (403 Forbidden).")
        if page.status != 200:
            raise HTTPException(status_code=502, detail=f"Unexpected status code from FBref: {page.status}")

        # Core Strategy: Prioritize the live-captured DOM snapshot over the static page.text object
        extracted_html = shared_result["live_html"] or page.text or ""
        
        logger.info(
            f"[{match_id}] Audit -> Scrapling Response Bytes: {len(page.text or '')} | "
            f"Live DOM Extracted Bytes: {len(extracted_html)}"
        )

        # Structural validation over the extracted source code
        if len(extracted_html) < 5000 or "scorebox" not in extracted_html:
            raise HTTPException(
                status_code=502,
                detail=f"Captured HTML is incomplete ({len(extracted_html)} bytes) or missing the 'scorebox' element.",
            )

        if "Just a moment" in extracted_html or "cf-turnstile" in extracted_html:
            raise HTTPException(status_code=502, detail="Cloudflare intercepted the request (Challenge unresolved).")

        logger.info(f"[{match_id}] Scrape successful ({len(extracted_html)} bytes)")
        return {"match_id": match_id, "status": "success", "html": extracted_html}

    except HTTPException:
        raise
    except Exception as error:
        logger.exception(f"[{match_id}] Unexpected error encountered during execution")
        raise HTTPException(status_code=500, detail=str(error))