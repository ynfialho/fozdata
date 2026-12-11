"""Violates http-client-outside-lume-http: HTTP clients live in lume_http only."""

import httpx  # expect
from requests import Session  # expect

client = httpx.Client()
session = Session()
