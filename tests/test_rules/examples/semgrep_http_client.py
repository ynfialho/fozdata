"""Violates http-client-outside-foz-http: HTTP clients live in foz_http only."""

import httpx  # expect
from requests import Session  # expect

client = httpx.Client()
session = Session()
