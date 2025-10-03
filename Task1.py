from __future__ import annotations

import os
import asyncio
from typing import List, Dict, Tuple, Optional, Any
from urllib.parse import urlparse, unquote, urljoin
import posixpath
import requests
import hashlib
from S3Service import S3Service, S3Error
from bs4 import BeautifulSoup
import re
import random
from typing import Sequence
import httpx
from Constants import aws_region,bls_endpoint,s3_bucket_name,rearc_file_prefix

class FetchError(Exception):
    def __init__(self, message: str, last_exception: Exception = None):
        super().__init__(message)
        self.last_exception = last_exception


class SyncError(Exception):
    """Base exception for sync errors."""


class SourceFetchError(SyncError):
    """Raised when fetching metadata or content from source fails."""

#Default headers as provided in task decription

DEFAULT_HEADERS = {
    "User-Agent": "NonProfitSoftwareDevProject/1.0 (+mailto:kawarmridul@gmail.com)",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate",
}


# Method for parsing the webpage or task 1
async def sleepWithCancel(seconds: float) -> None:
    try:
        await asyncio.sleep(seconds)
    except asyncio.CancelledError:
        raise

#Additional API handling in case the public resource is down (High probability)
def additionalTime(attempt: int, base: float, maximum: float, jitter: float) -> float:
    backoff = base * (2 ** (attempt - 1))
    backoff = min(backoff, maximum)
    if jitter > 0:
        backoff = backoff + random.uniform(0, backoff * jitter)
    return backoff

#Additional API handling in case the public resource is down (High probability)
def parseRetryAfterFromResponse(retryAfterHeader: str) -> float | None:
    if not retryAfterHeader:
        return None
    retryAfterHeader = retryAfterHeader.strip()
    if retryAfterHeader.isdigit():
        try:
            return float(int(retryAfterHeader))
        except Exception:
            return None
    return None

#Get call to fetch the HTML highlighting all the files present on the bls link
async def fetchHtml(
        # This method can be improved by adding logging instead of raising exception wherever applicable
        # to mimick production level code
        url: str,
        *,
        timeout: float = 30.0,
        maxRetries: int = 5,
        backoff: float = 0.5,
        maxBackoff: float = 60.0,
        jitter: float = 0.3,
        retryStatuses: Sequence[int] = (429, 500, 502, 503, 504),
        validateContentType: bool = True,
        expectedContentSubstr: str = "text/html",
) -> str:
    lastException: Exception = None
    attempts = maxRetries + 1
    client = httpx.AsyncClient(
        headers=DEFAULT_HEADERS,
        timeout=httpx.Timeout(timeout, connect=30.0),
    )
    try:
        for attempt in range(1, attempts + 1):
            try:
                resp = await client.get(url)
                status = resp.status_code

                if status in retryStatuses:
                    retryAfter = parseRetryAfterFromResponse(resp.headers.get("Retry-After"))
                    lastException = httpx.HTTPStatusError(f"Retryable status {status} received", request=resp.request,
                                                          response=resp)
                    if attempt == attempts:
                        break
                    wait = retryAfter if retryAfter is not None else additionalTime(attempt, backoff, maxBackoff,
                                                                                    jitter)
                    await sleepWithCancel(wait)
                    continue

                resp.raise_for_status()

                if validateContentType:
                    ct = resp.headers.get("Content-Type", "")
                    if expectedContentSubstr not in ct.lower():
                        pass

                return resp.text

            except httpx.RequestError as re:
                lastException = re
                if attempt == attempts:
                    break
                wait = additionalTime(attempt, backoff, maxBackoff, jitter)
                await sleepWithCancel(wait)
                continue
            except httpx.HTTPStatusError as he:
                lastException = he
                break
            except Exception as e:
                lastException = e
                break

        raise FetchError("Failed to fetch " + url + " after" + lastException + " attempts")

    finally:
        await client.aclose()

#Extracting file names from HTML
def extractFilenames(html: str):
    parsedHTML = BeautifulSoup(html, "html.parser")

    fileStruct = parsedHTML.find("pre")
    if fileStruct is None:
        raise ValueError("The structure of HTML has changed. Please change the code accordingly")

    files = fileStruct.find_all("a")

    if not files:
        raise ValueError("No links found inside block")

    validRegex = re.compile(r"^[A-Za-z0-9_.-]+$")

    filenames = []
    invalid = []

    for file in files:
        fileName = file.get_text(strip=True)
        if fileName.startswith("[") and "Parent" in fileName:
            continue
        if not fileName:
            continue
        if validRegex.match(fileName):
            filenames.append(fileName)
        else:
            invalid.append(fileName)

    if invalid:
        raise ValueError("Found filenames with unexpected format")
    return filenames


def urlToObjectKey(url: str, s3Prefix: str = "") -> str:
    parsed = urlparse(url)
    path = unquote(parsed.path.lstrip("/"))
    if s3Prefix:
        return posixpath.join(s3Prefix.rstrip("/"), path)
    return path


def computeStreamSha256(url: str, timeout: int = 30, chunk_size: int = 8192) -> str:
    h = hashlib.sha256()
    try:
        with requests.get(url, stream=True, timeout=timeout) as r:
            r.raise_for_status()
            for chunk in r.iter_content(chunk_size):
                if chunk:
                    h.update(chunk)
    except requests.RequestException as exc:
        raise SourceFetchError(f"Failed to download for checksum {url}: {exc}") from exc
    return h.hexdigest()


def headUrl(url: str, timeout: int = 10) -> Dict[str, Optional[str]]:
    try:
        resp = requests.head(url, headers=DEFAULT_HEADERS,allow_redirects=True, timeout=timeout)
        resp.raise_for_status()
    except requests.RequestException as exc:
        raise SourceFetchError(f"HEAD failed for {url}: {exc}") from exc
    headers = resp.headers
    return {
        "ETag": headers.get("ETag"),
        "LastModified": headers.get("Last-Modified"),
        "ContentLength": headers.get("Content-Length"),
        "ContentType": headers.get("Content-Type"),
    }

#Actions required to bring in S3 bucket in sync with the bls website
def computeSyncActions(
    fileUrls: Sequence[str],
    s3Service: S3Service,
    bucket: str,
    s3Prefix: str = "",
    base_url: Optional[str] = None
) -> Tuple[Dict[str, Dict], List[str], List[str]]:
    if not fileUrls:
        return {}, [], []

    s3ObjectsMap = s3Service.listObjectsMap(bucket, prefix=s3Prefix)

    fileMap: Dict[str, str] = {}

    for raw in fileUrls:
        if not raw:
            continue
        url = raw.strip()
        parsed = urlparse(url)
        if not parsed.scheme:
            if not base_url:
                raise ValueError(f"Relative URL '{url}' supplied but no base_url provided")
            full_url = urljoin(base_url, url)
        else:
            full_url = url
        key = urlToObjectKey(full_url, s3Prefix)
        fileMap[key] = full_url

    s3Keys = set(s3ObjectsMap.keys())
    sourceKeys = set(fileMap.keys())
    deletes = sorted(list(s3Keys - sourceKeys))

    uploads: Dict[str, Dict] = {}
    unchanged: List[str] = []

    for key, url in fileMap.items():
        s3Obj = s3ObjectsMap.get(key)
        srcMeta = headUrl(url)

        srcEtag = srcMeta.get("ETag")
        if isinstance(srcEtag, str):
            srcEtag = srcEtag.strip('"')
        srcLen = int(srcMeta["ContentLength"]) if srcMeta.get("ContentLength") else None

        if s3Obj is None:
            uploads[key] = {"url": url, "source_meta": srcMeta}
            continue

        s3Etag = s3Obj.get("ETag")
        s3Size = s3Obj.get("Size")

        if s3Etag and srcEtag and (s3Etag == srcEtag):
            unchanged.append(key)
            continue

        if (srcLen is not None) and (s3Size is not None) and (srcLen == s3Size) and (not srcEtag):
            unchanged.append(key)
            continue

        uploads[key] = {"url": url, "source_meta": srcMeta}

    return uploads, deletes, unchanged

#Bringing the S3 bucket in sync with the website by uploading or deleting the files.
async def applySyncActions(
        s3_service: S3Service,
        bucket: str,
        uploads: Dict[str, Dict],
        deletes: List[str],
        dry_run: bool = False
) -> Dict:
    summary = {"uploaded": [], "upload_failed": [], "deleted": [], "delete_failed": [], "upload_planned": [],
               "delete_planned": []}

    if uploads:
        if dry_run:
            summary["upload_planned"] = list(uploads.keys())
        else:
            for key, info in uploads.items():
                url = info["url"]
                content_type = info["source_meta"].get("ContentType")
                try:
                    with requests.get(url, headers=DEFAULT_HEADERS, stream=True, timeout=60) as resp:
                        resp.raise_for_status()
                        await s3_service.uploadFileObj(resp.raw, bucket, key,
                                                  extra_args={"ContentType": content_type} if content_type else None)
                    summary["uploaded"].append(key)
                except requests.RequestException as exc:
                    summary["upload_failed"].append((key, f"Failed to fetch source: {exc}"))
                except S3Error as exc:
                    summary["upload_failed"].append((key, f"S3 upload error: {exc}"))
                except Exception as exc:
                    summary["upload_failed"].append((key, f"Unexpected error: {exc}"))

    if deletes:
        if dry_run:
            summary["delete_planned"] = deletes
        else:
            try:
                await s3_service.deleteObjects(bucket, deletes)
                summary["deleted"].extend(deletes)
            except S3Error as exc:
                summary["delete_failed"].append((deletes, str(exc)))
            except Exception as exc:
                summary["delete_failed"].append((deletes, f"Unexpected delete error: {exc}"))

    return summary


async def syncWebsiteToS3(
        files: List[str],
        bucket: str,
        s3Prefix: str = "",
        baseUrl: str = "",
        dryRun: bool = False) -> Dict:
    s3Service = S3Service(aws_region)
    uploads, deletes, unchanged = computeSyncActions(files, s3Service, bucket, s3Prefix, baseUrl)
    summary_meta = {
        "source_count": len(files),
        "uploads_count": len(uploads),
        "deletes_count": len(deletes),
        "unchanged_count": len(unchanged),
    }
    result = await applySyncActions(s3Service, bucket, uploads, deletes)
    summary_meta.update(result)
    return summary_meta

#Lambda function for the pipeline. Will upload this code in AWS SDK
async def lambda_Delegate(event: Any, context: Any) -> Dict[str, Any]:
    url = bls_endpoint.rstrip("/") + "/pub/time.series/pr"
    html = asyncio.run(fetchHtml(url, timeout=20.0, maxRetries=3, backoff=1.0, maxBackoff=10.0))
    files = extractFilenames(html)
    summary = await syncWebsiteToS3(files, bucket=s3_bucket_name, s3Prefix=rearc_file_prefix, dryRun=False)
    return {"status": "ok", "summary": summary}


async def main():
    baseUrl = bls_endpoint
    assignmentBucket = s3_bucket_name
    s3FilePrefix = rearc_file_prefix

    # Ideally should be user variables to handle any page from bls
    firstArgument = "pub/"
    secondArgument = "time.series/"
    thirdArgument = "pr/"

    url = baseUrl + firstArgument + secondArgument + thirdArgument

    apiResponse = await fetchHtml(url, timeout=20)

    try:
        files = extractFilenames(apiResponse)
        # Can be added to logs for production level code for debugging.
        print(len(files))
        print(files)

    except ValueError as e:
        raise e

    try:
        out = await syncWebsiteToS3(files, assignmentBucket, s3FilePrefix, url)
        print("Summary:", out)
    except (SyncError, S3Error, SourceFetchError) as exc:
        print("Sync failed:", exc)


if __name__ == "__main__":
    asyncio.run(main())