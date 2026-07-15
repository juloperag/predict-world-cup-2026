from curl_cffi import requests as cffi_requests
from fastapi import FastAPI, HTTPException

app = FastAPI()

@app.get("/scrape/{match_id}")
async def scrape_match(match_id: str):
    url = f"https://fbref.com/en/matches/{match_id}/"
    try:
        r = cffi_requests.get(
            url,
            impersonate="chrome124",  # imita el TLS/JA3 fingerprint de Chrome real
            timeout=15
        )
        if r.status_code != 200 or "Just a moment" in r.text:
            raise HTTPException(status_code=502, detail="Cloudflare challenge no superado")
        return {"match_id": match_id, "status": "success", "html": r.text}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))