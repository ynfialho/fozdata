"""Violates http-client-outside-lume-http: HTTP clients live in lume_http only."""

import httpx
from requests import Session

client = httpx.Client()
session = Session()
