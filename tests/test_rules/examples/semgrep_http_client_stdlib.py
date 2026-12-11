"""Violates http-client-outside-lume-http with stdlib and other clients."""

import http.client  # expect
import urllib.request  # expect
from http import client  # expect
from urllib.request import urlopen  # expect

import aiohttp  # expect
import urllib3  # expect
from urllib3 import PoolManager  # expect

__all__ = ["PoolManager", "aiohttp", "client", "http", "urllib", "urllib3", "urlopen"]
