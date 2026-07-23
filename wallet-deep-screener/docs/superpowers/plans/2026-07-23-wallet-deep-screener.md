# Wallet Deep Screener Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Telegram bot that, given one Solana wallet address, traces its funding history back to a root wallet (exchange or "no further source"), then maps the family of wallets funded from that same root into levels 0–6+, storing everything in a database and proactively notifying the owner when a tracked wallet's idle/active status changes.

**Architecture:** Single Python process ("monolith modular") deployed as a systemd service. Six focused modules — `solscan_client`, `exchange_labels`, `tracer`, `classifier`, `storage`, `bot` — plus `scheduler` for periodic re-checks, wired together in `main.py`. `tracer.py` contains the core algorithm and only depends on plain data + an injected client/label-lookup, so it can be fully unit tested without hitting Solscan.

**Tech Stack:** Python 3.11+, `python-telegram-bot[job-queue]` (async, v21), `APScheduler` (`AsyncIOScheduler`, runs inside the bot's event loop), `SQLAlchemy` 2.0 + SQLite, `requests`, `python-dotenv`, `pytest` + `pytest-asyncio`.

## Global Constraints

- Solana only, single Telegram chat (one owner), no web dashboard — see spec section 2.
- Data source: Solscan **Public API** (free, rate-limited) — all calls sequential, retry + exponential backoff. Spec section 7.
- Level scheme: Level 0 = root (labeled DEX/CEX, or no traceable incoming history). Levels 1–5 = explicit hop distance from root. Level 6 = catch-all bucket for anything beyond 5 hops, not expanded further. Spec section 3.
- Fase 1 (backward trace to find root) is **linear**: follow only the single largest incoming sender per hop, max 8 hops before forcing a fallback root. Spec section 4.
- Fase 2 (forward trace from root) is **branching**: top-N largest counterparties per hop, default N = 5. Spec section 4/5.
- Cross-token value ranking uses USD-equivalent value; transfers below the dust threshold (default $1) are ignored entirely. Spec section 5.
- Idle threshold: total wallet value < $5 (default, configurable) → `idle`, else `active`. Spec section 4.
- Scheduler interval: every 6 hours (default, configurable). Spec section 10.
- Config defaults live in one place (`src/config.py`, loaded from environment/`.env`), never hardcoded elsewhere: `TOP_N_PER_HOP=5`, `MAX_BACKWARD_HOPS=8`, `MAX_FORWARD_LEVEL=5`, `IDLE_THRESHOLD_USD=5.0`, `DUST_THRESHOLD_USD=1.0`, `SCHEDULER_INTERVAL_HOURS=6`.
- `storage.py` is the **only** module that opens a DB session or issues a query — every other module goes through its public methods. Spec section 11.

---

## File Structure

```
wallet-deep-screener/
├── requirements.txt
├── pytest.ini
├── .gitignore
├── .env.example
├── main.py                        # entrypoint: wiring + run_polling (Task 13)
├── deploy/
│   └── wallet-deep-screener.service   # systemd unit (Task 13)
├── src/
│   ├── __init__.py
│   ├── config.py                  # Settings dataclass + load_settings() (Task 1)
│   ├── models.py                  # Transfer, TokenHolding, WalletBalance (Task 2)
│   ├── exchange_labels.py         # seed list + lookup_label() (Task 3)
│   ├── solscan_client.py          # SolscanClient (Task 4)
│   ├── storage.py                 # ORM models + Storage repository (Task 5)
│   ├── classifier.py              # classify_status() (Task 6)
│   ├── tracer.py                  # trace_backward/trace_forward/trace_wallet (Tasks 7-8)
│   ├── bot.py                     # Telegram command handlers (Tasks 9-11)
│   └── scheduler.py                # periodic status check + notify (Task 12)
├── tests/
│   ├── __init__.py
│   ├── test_config.py
│   ├── test_models.py
│   ├── test_exchange_labels.py
│   ├── test_solscan_client.py
│   ├── test_storage.py
│   ├── test_classifier.py
│   ├── test_tracer.py
│   ├── test_bot.py
│   ├── test_scheduler.py
│   └── test_main.py
└── README.md                      # setup + deploy instructions (Task 13)
```

---

### Task 1: Project Scaffolding & Config

**Files:**
- Create: `requirements.txt`
- Create: `pytest.ini`
- Create: `.gitignore`
- Create: `.env.example`
- Create: `src/__init__.py`
- Create: `tests/__init__.py`
- Create: `src/config.py`
- Test: `tests/test_config.py`

**Interfaces:**
- Produces: `Settings` dataclass with fields `telegram_bot_token: str`, `telegram_chat_id: int`, `database_path: str`, `top_n_per_hop: int`, `max_backward_hops: int`, `max_forward_level: int`, `idle_threshold_usd: float`, `dust_threshold_usd: float`, `scheduler_interval_hours: int`, `solscan_api_base: str`. `load_settings() -> Settings`, raises `ValueError` if `TELEGRAM_BOT_TOKEN` or `TELEGRAM_CHAT_ID` is missing.

- [ ] **Step 1: Create scaffolding files**

Run:
```bash
mkdir -p src tests deploy
touch src/__init__.py tests/__init__.py
```

Create `requirements.txt`:
```
python-telegram-bot[job-queue]==21.7
APScheduler==3.10.4
SQLAlchemy==2.0.36
requests==2.32.3
python-dotenv==1.0.1
pytest==8.3.3
pytest-asyncio==0.24.0
```

Create `pytest.ini`:
```ini
[pytest]
pythonpath = .
asyncio_mode = auto
```

Create `.gitignore`:
```
__pycache__/
*.pyc
.env
*.db
.venv/
venv/
```

Create `.env.example`:
```
TELEGRAM_BOT_TOKEN=your-telegram-bot-token-here
TELEGRAM_CHAT_ID=123456789
DATABASE_PATH=wallet_screener.db
TOP_N_PER_HOP=5
MAX_BACKWARD_HOPS=8
MAX_FORWARD_LEVEL=5
IDLE_THRESHOLD_USD=5.0
DUST_THRESHOLD_USD=1.0
SCHEDULER_INTERVAL_HOURS=6
SOLSCAN_API_BASE=https://public-api.solscan.io
```

Run:
```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
```

- [ ] **Step 2: Write the failing test for config**

Create `tests/test_config.py`:
```python
import pytest

from src.config import load_settings


def test_load_settings_uses_env_values(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "999")
    monkeypatch.setenv("TOP_N_PER_HOP", "3")
    settings = load_settings()
    assert settings.telegram_bot_token == "test-token"
    assert settings.telegram_chat_id == 999
    assert settings.top_n_per_hop == 3


def test_load_settings_applies_defaults(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "999")
    for key in ["TOP_N_PER_HOP", "MAX_BACKWARD_HOPS", "MAX_FORWARD_LEVEL",
                "IDLE_THRESHOLD_USD", "DUST_THRESHOLD_USD", "SCHEDULER_INTERVAL_HOURS"]:
        monkeypatch.delenv(key, raising=False)
    settings = load_settings()
    assert settings.top_n_per_hop == 5
    assert settings.max_backward_hops == 8
    assert settings.max_forward_level == 5
    assert settings.idle_threshold_usd == 5.0
    assert settings.dust_threshold_usd == 1.0
    assert settings.scheduler_interval_hours == 6


def test_load_settings_raises_without_token(monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "999")
    with pytest.raises(ValueError):
        load_settings()


def test_load_settings_raises_without_chat_id(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    with pytest.raises(ValueError):
        load_settings()
```

- [ ] **Step 3: Run test to verify it fails**

Run: `pytest tests/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.config'`

- [ ] **Step 4: Implement `src/config.py`**

```python
import os
from dataclasses import dataclass


@dataclass
class Settings:
    telegram_bot_token: str
    telegram_chat_id: int
    database_path: str
    top_n_per_hop: int
    max_backward_hops: int
    max_forward_level: int
    idle_threshold_usd: float
    dust_threshold_usd: float
    scheduler_interval_hours: int
    solscan_api_base: str


def load_settings() -> Settings:
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id_raw = os.environ.get("TELEGRAM_CHAT_ID")
    if not token:
        raise ValueError("TELEGRAM_BOT_TOKEN environment variable is required")
    if not chat_id_raw:
        raise ValueError("TELEGRAM_CHAT_ID environment variable is required")

    return Settings(
        telegram_bot_token=token,
        telegram_chat_id=int(chat_id_raw),
        database_path=os.environ.get("DATABASE_PATH", "wallet_screener.db"),
        top_n_per_hop=int(os.environ.get("TOP_N_PER_HOP", "5")),
        max_backward_hops=int(os.environ.get("MAX_BACKWARD_HOPS", "8")),
        max_forward_level=int(os.environ.get("MAX_FORWARD_LEVEL", "5")),
        idle_threshold_usd=float(os.environ.get("IDLE_THRESHOLD_USD", "5.0")),
        dust_threshold_usd=float(os.environ.get("DUST_THRESHOLD_USD", "1.0")),
        scheduler_interval_hours=int(os.environ.get("SCHEDULER_INTERVAL_HOURS", "6")),
        solscan_api_base=os.environ.get("SOLSCAN_API_BASE", "https://public-api.solscan.io"),
    )
```

- [ ] **Step 5: Run test to verify it passes**

Run: `pytest tests/test_config.py -v`
Expected: PASS (4 tests)

- [ ] **Step 6: Commit**

```bash
git add requirements.txt pytest.ini .gitignore .env.example src/__init__.py tests/__init__.py src/config.py tests/test_config.py
git commit -m "feat: add project scaffolding and config loader"
```

---

### Task 2: Data Models

**Files:**
- Create: `src/models.py`
- Test: `tests/test_models.py`

**Interfaces:**
- Produces: `Transfer(from_address: str, to_address: str, token_mint: str | None, amount: float, usd_value: float, tx_time: str, tx_signature: str)`, `TokenHolding(token_mint: str | None, amount: float, usd_value: float)`, `WalletBalance(address: str, sol_balance: float, holdings: list[TokenHolding], total_usd_value: float)`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_models.py`:
```python
from src.models import Transfer, TokenHolding, WalletBalance


def test_transfer_holds_all_fields():
    t = Transfer(
        from_address="A", to_address="B", token_mint=None,
        amount=1.5, usd_value=150.0, tx_time="2026-01-01T00:00:00Z", tx_signature="sig1",
    )
    assert t.from_address == "A"
    assert t.to_address == "B"
    assert t.token_mint is None
    assert t.usd_value == 150.0


def test_wallet_balance_holds_holdings_list():
    holding = TokenHolding(token_mint="MINT1", amount=10.0, usd_value=5.0)
    balance = WalletBalance(address="A", sol_balance=2.0, holdings=[holding], total_usd_value=205.0)
    assert balance.sol_balance == 2.0
    assert balance.holdings[0].token_mint == "MINT1"
    assert balance.total_usd_value == 205.0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_models.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.models'`

- [ ] **Step 3: Implement `src/models.py`**

```python
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Transfer:
    from_address: str
    to_address: str
    token_mint: Optional[str]
    amount: float
    usd_value: float
    tx_time: str
    tx_signature: str


@dataclass
class TokenHolding:
    token_mint: Optional[str]
    amount: float
    usd_value: float


@dataclass
class WalletBalance:
    address: str
    sol_balance: float
    holdings: list[TokenHolding] = field(default_factory=list)
    total_usd_value: float = 0.0
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_models.py -v`
Expected: PASS (2 tests)

- [ ] **Step 5: Commit**

```bash
git add src/models.py tests/test_models.py
git commit -m "feat: add Transfer/TokenHolding/WalletBalance data models"
```

---

### Task 3: Exchange Label Registry

**Files:**
- Create: `src/exchange_labels.py`
- Test: `tests/test_exchange_labels.py`

**Interfaces:**
- Consumes: nothing (pure module).
- Produces: `SEED_EXCHANGE_LABELS: dict[str, str]`, `lookup_label(address: str, solscan_label: str | None = None, extra_labels: dict[str, str] | None = None) -> str | None`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_exchange_labels.py`:
```python
from src.exchange_labels import lookup_label, SEED_EXCHANGE_LABELS


def test_lookup_label_returns_none_when_unknown():
    assert lookup_label("UNKNOWN_ADDRESS") is None


def test_lookup_label_uses_seed_list():
    SEED_EXCHANGE_LABELS["SEED_TEST_ADDR"] = "Seed Exchange"
    try:
        assert lookup_label("SEED_TEST_ADDR") == "Seed Exchange"
    finally:
        del SEED_EXCHANGE_LABELS["SEED_TEST_ADDR"]


def test_lookup_label_uses_solscan_label_as_fallback():
    assert lookup_label("SOME_ADDR", solscan_label="Coinbase") == "Coinbase"


def test_lookup_label_prefers_extra_labels_over_seed_and_solscan():
    SEED_EXCHANGE_LABELS["SEED_TEST_ADDR2"] = "Seed Exchange"
    try:
        result = lookup_label(
            "SEED_TEST_ADDR2",
            solscan_label="From Solscan",
            extra_labels={"SEED_TEST_ADDR2": "Manually Added Name"},
        )
        assert result == "Manually Added Name"
    finally:
        del SEED_EXCHANGE_LABELS["SEED_TEST_ADDR2"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_exchange_labels.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.exchange_labels'`

- [ ] **Step 3: Implement `src/exchange_labels.py`**

```python
from typing import Optional

# Seed list of well-known Solana DEX/CEX wallet addresses. Empty by default —
# populate with real addresses as you identify them, or add them at runtime
# via the /add_exchange_label bot command (stored in the exchange_labels DB
# table, which always takes priority over this seed list).
SEED_EXCHANGE_LABELS: dict[str, str] = {}


def lookup_label(
    address: str,
    solscan_label: Optional[str] = None,
    extra_labels: Optional[dict[str, str]] = None,
) -> Optional[str]:
    """Return the DEX/CEX label for `address`, or None if it isn't known.

    Priority: manually added labels (extra_labels, from the exchange_labels
    DB table) > static seed list > label reported by Solscan itself.
    """
    if extra_labels and address in extra_labels:
        return extra_labels[address]
    if address in SEED_EXCHANGE_LABELS:
        return SEED_EXCHANGE_LABELS[address]
    if solscan_label:
        return solscan_label
    return None
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_exchange_labels.py -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add src/exchange_labels.py tests/test_exchange_labels.py
git commit -m "feat: add exchange label lookup with seed/manual/solscan priority"
```

---

### Task 4: Solscan API Client

**Files:**
- Create: `src/solscan_client.py`
- Test: `tests/test_solscan_client.py`

**Interfaces:**
- Consumes: `Transfer`, `TokenHolding`, `WalletBalance` from `src/models.py` (Task 2).
- Produces: `SolscanAPIError(Exception)`, `SolscanClient(base_url: str, max_retries: int = 3, backoff_seconds: float = 2.0, session=None, sleep_fn=time.sleep)` with methods `get_incoming_transfers(address, limit=20) -> list[Transfer]`, `get_outgoing_transfers(address, limit=20) -> list[Transfer]`, `get_balance(address) -> WalletBalance`, `get_account_label(address) -> str | None`.

- [ ] **Step 1: Verify the real Solscan Public API response shape**

The parser below assumes field names typical of Solscan's public account/transfer endpoints (`src`, `dst`, `token_address`, `amount`, `amount_usd`, `block_time`, `tx_hash`, `tag`). Solscan's public API has changed shape before, so before trusting this in production, verify it against the live API:

Run (replace `<ADDRESS>` with any real Solana wallet address):
```bash
curl -s "https://public-api.solscan.io/account/<ADDRESS>" | python3 -m json.tool | head -50
curl -s "https://public-api.solscan.io/account/transfer?address=<ADDRESS>&type=in&limit=5" | python3 -m json.tool | head -50
curl -s "https://public-api.solscan.io/account/tokens?address=<ADDRESS>" | python3 -m json.tool | head -50
```

Compare the actual field names in the response to the `FIELD_*` constants at the top of `src/solscan_client.py` (Step 3 below) and to the fields read in `get_balance`/`get_account_label`. If they differ, update those constants/field reads — the rest of the client (retry logic, method signatures) does not need to change. Note any discrepancy found here before moving on.

- [ ] **Step 2: Write the failing tests**

Create `tests/test_solscan_client.py`:
```python
from unittest.mock import MagicMock

import pytest

from src.solscan_client import SolscanAPIError, SolscanClient


def _mock_response(status_code, json_data=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data or {}
    resp.text = text
    return resp


def test_get_incoming_transfers_parses_response():
    session = MagicMock()
    session.get.return_value = _mock_response(200, {
        "data": [
            {
                "src": "SENDER1", "dst": "RECEIVER1", "token_address": None,
                "amount": 1.5, "amount_usd": 150.0,
                "block_time": "2026-01-01T00:00:00Z", "tx_hash": "sig1",
            },
        ]
    })
    client = SolscanClient("https://public-api.solscan.io", session=session)
    transfers = client.get_incoming_transfers("RECEIVER1")
    assert len(transfers) == 1
    assert transfers[0].from_address == "SENDER1"
    assert transfers[0].to_address == "RECEIVER1"
    assert transfers[0].usd_value == 150.0


def test_get_retries_on_rate_limit_then_succeeds():
    session = MagicMock()
    session.get.side_effect = [
        _mock_response(429, text="rate limited"),
        _mock_response(200, {"data": []}),
    ]
    sleeps = []
    client = SolscanClient("https://public-api.solscan.io", session=session, sleep_fn=sleeps.append)
    transfers = client.get_incoming_transfers("ADDR")
    assert transfers == []
    assert session.get.call_count == 2
    assert len(sleeps) == 1


def test_get_raises_after_max_retries():
    session = MagicMock()
    session.get.return_value = _mock_response(500, text="server error")
    client = SolscanClient(
        "https://public-api.solscan.io", session=session, max_retries=2, sleep_fn=lambda s: None
    )
    with pytest.raises(SolscanAPIError):
        client.get_incoming_transfers("ADDR")
    assert session.get.call_count == 2


def test_get_balance_separates_sol_and_tokens():
    session = MagicMock()
    session.get.return_value = _mock_response(200, {
        "data": [
            {"token_address": None, "amount": 2.0, "amount_usd": 300.0},
            {"token_address": "MINT123", "amount": 100.0, "amount_usd": 50.0},
        ]
    })
    client = SolscanClient("https://public-api.solscan.io", session=session)
    balance = client.get_balance("ADDR")
    assert balance.sol_balance == 2.0
    assert balance.total_usd_value == 350.0
    assert len(balance.holdings) == 1
    assert balance.holdings[0].token_mint == "MINT123"


def test_get_account_label_returns_tag_when_present():
    session = MagicMock()
    session.get.return_value = _mock_response(200, {"tag": "Binance Hot Wallet"})
    client = SolscanClient("https://public-api.solscan.io", session=session)
    assert client.get_account_label("ADDR") == "Binance Hot Wallet"


def test_get_account_label_returns_none_when_absent():
    session = MagicMock()
    session.get.return_value = _mock_response(200, {})
    client = SolscanClient("https://public-api.solscan.io", session=session)
    assert client.get_account_label("ADDR") is None
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `pytest tests/test_solscan_client.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.solscan_client'`

- [ ] **Step 4: Implement `src/solscan_client.py`**

```python
import time
from typing import Optional

import requests

from src.models import TokenHolding, Transfer, WalletBalance

FIELD_TRANSFER_SRC = "src"
FIELD_TRANSFER_DST = "dst"
FIELD_TRANSFER_TOKEN = "token_address"
FIELD_TRANSFER_AMOUNT = "amount"
FIELD_TRANSFER_AMOUNT_USD = "amount_usd"
FIELD_TRANSFER_TIME = "block_time"
FIELD_TRANSFER_SIGNATURE = "tx_hash"


class SolscanAPIError(Exception):
    """Raised when the Solscan API returns an error after all retries."""


class SolscanClient:
    def __init__(
        self,
        base_url: str,
        max_retries: int = 3,
        backoff_seconds: float = 2.0,
        session: Optional[requests.Session] = None,
        sleep_fn=time.sleep,
    ):
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()
        self._sleep = sleep_fn

    def _get(self, path: str, params: Optional[dict] = None) -> dict:
        url = f"{self.base_url}{path}"
        last_error: Optional[Exception] = None
        for attempt in range(1, self.max_retries + 1):
            response = self.session.get(url, params=params, timeout=15)
            if response.status_code == 200:
                return response.json()
            if response.status_code == 429:
                last_error = SolscanAPIError(f"Rate limited on {path} (attempt {attempt})")
                self._sleep(self.backoff_seconds * attempt)
                continue
            last_error = SolscanAPIError(
                f"Solscan API error {response.status_code} on {path}: {response.text[:200]}"
            )
            self._sleep(self.backoff_seconds)
        raise last_error

    def get_incoming_transfers(self, address: str, limit: int = 20) -> list[Transfer]:
        data = self._get("/account/transfer", params={"address": address, "type": "in", "limit": limit})
        return [self._parse_transfer(item) for item in data.get("data", [])]

    def get_outgoing_transfers(self, address: str, limit: int = 20) -> list[Transfer]:
        data = self._get("/account/transfer", params={"address": address, "type": "out", "limit": limit})
        return [self._parse_transfer(item) for item in data.get("data", [])]

    def get_balance(self, address: str) -> WalletBalance:
        data = self._get("/account/tokens", params={"address": address})
        holdings: list[TokenHolding] = []
        total_usd = 0.0
        sol_balance = 0.0
        for item in data.get("data", []):
            token_mint = item.get(FIELD_TRANSFER_TOKEN)
            amount = float(item.get("amount", 0) or 0)
            usd_value = float(item.get("amount_usd", 0) or 0)
            total_usd += usd_value
            if token_mint is None:
                sol_balance = amount
            else:
                holdings.append(TokenHolding(token_mint=token_mint, amount=amount, usd_value=usd_value))
        return WalletBalance(
            address=address, sol_balance=sol_balance, holdings=holdings, total_usd_value=total_usd
        )

    def get_account_label(self, address: str) -> Optional[str]:
        data = self._get("/account", params={"address": address})
        return data.get("tag") or data.get("account_label") or None

    @staticmethod
    def _parse_transfer(item: dict) -> Transfer:
        return Transfer(
            from_address=item[FIELD_TRANSFER_SRC],
            to_address=item[FIELD_TRANSFER_DST],
            token_mint=item.get(FIELD_TRANSFER_TOKEN),
            amount=float(item.get(FIELD_TRANSFER_AMOUNT, 0) or 0),
            usd_value=float(item.get(FIELD_TRANSFER_AMOUNT_USD, 0) or 0),
            tx_time=str(item.get(FIELD_TRANSFER_TIME, "")),
            tx_signature=str(item.get(FIELD_TRANSFER_SIGNATURE, "")),
        )
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `pytest tests/test_solscan_client.py -v`
Expected: PASS (6 tests)

- [ ] **Step 6: Commit**

```bash
git add src/solscan_client.py tests/test_solscan_client.py
git commit -m "feat: add Solscan Public API client with retry/backoff"
```

---

### Task 5: Storage Layer (Schema + Repository)

**Files:**
- Create: `src/storage.py`
- Test: `tests/test_storage.py`

**Interfaces:**
- Produces ORM models `Wallet`, `Screening`, `WalletEdge`, `StatusHistory`, `ExchangeLabel`, and `Storage(database_url: str)` with methods: `upsert_wallet(address, label=None, balance_usd=None, status=None, checked_at=None) -> None`, `get_wallet(address) -> Wallet | None`, `create_screening(input_wallet_address) -> int`, `finish_screening(screening_id, root_wallet_address, status, is_fallback_root) -> None`, `get_screening_by_id(screening_id) -> Screening | None`, `get_latest_screening_for_wallet(address) -> Screening | None`, `add_edge(screening_id, from_wallet, to_wallet, level, total_value_usd, last_tx_at) -> None`, `get_edges_for_screening(screening_id) -> list[WalletEdge]`, `record_status_history(wallet_address, status) -> None`, `get_latest_status(wallet_address) -> str | None`, `list_wallets_by_status(status) -> list[Wallet]`, `list_all_wallets() -> list[Wallet]`, `add_exchange_label(address, name, source="manual") -> None`, `get_all_exchange_labels() -> dict[str, str]`.
- This is the **only** module that touches the database directly (Global Constraints).

- [ ] **Step 1: Write the failing tests**

Create `tests/test_storage.py`:
```python
import pytest

from src.storage import Storage


@pytest.fixture
def storage(tmp_path):
    db_path = tmp_path / "test.db"
    return Storage(f"sqlite:///{db_path}")


def test_upsert_wallet_creates_and_updates(storage):
    storage.upsert_wallet("ADDR1", label="Binance", balance_usd=100.0, status="active")
    wallet = storage.get_wallet("ADDR1")
    assert wallet.label == "Binance"
    assert wallet.last_balance_usd == 100.0
    assert wallet.status == "active"

    storage.upsert_wallet("ADDR1", balance_usd=0.0, status="idle")
    wallet = storage.get_wallet("ADDR1")
    assert wallet.label == "Binance"  # unchanged when not passed again
    assert wallet.last_balance_usd == 0.0
    assert wallet.status == "idle"


def test_get_wallet_returns_none_when_missing(storage):
    assert storage.get_wallet("UNKNOWN") is None


def test_create_and_finish_screening(storage):
    screening_id = storage.create_screening("INPUT_ADDR")
    assert isinstance(screening_id, int)

    storage.finish_screening(
        screening_id, root_wallet_address="ROOT_ADDR", status="completed", is_fallback_root=False
    )
    screening = storage.get_latest_screening_for_wallet("INPUT_ADDR")
    assert screening.root_wallet_address == "ROOT_ADDR"
    assert screening.status == "completed"
    assert screening.is_fallback_root is False


def test_get_screening_by_id(storage):
    screening_id = storage.create_screening("INPUT_ADDR")
    storage.finish_screening(screening_id, "ROOT_ADDR", "completed", False)
    screening = storage.get_screening_by_id(screening_id)
    assert screening.id == screening_id
    assert screening.root_wallet_address == "ROOT_ADDR"


def test_get_screening_by_id_returns_none_when_missing(storage):
    assert storage.get_screening_by_id(9999) is None


def test_add_edge_and_get_edges_for_screening(storage):
    screening_id = storage.create_screening("INPUT_ADDR")
    storage.add_edge(screening_id, "ROOT", "CHILD1", level=1, total_value_usd=500.0, last_tx_at="2026-01-01")
    edges = storage.get_edges_for_screening(screening_id)
    assert len(edges) == 1
    assert edges[0].from_wallet == "ROOT"
    assert edges[0].to_wallet == "CHILD1"
    assert edges[0].level == 1


def test_status_history_tracks_latest(storage):
    storage.record_status_history("ADDR1", "active")
    storage.record_status_history("ADDR1", "idle")
    assert storage.get_latest_status("ADDR1") == "idle"


def test_get_latest_status_returns_none_when_no_history(storage):
    assert storage.get_latest_status("ADDR1") is None


def test_list_wallets_by_status(storage):
    storage.upsert_wallet("A", status="active")
    storage.upsert_wallet("B", status="idle")
    storage.upsert_wallet("C", status="active")
    active = storage.list_wallets_by_status("active")
    assert {w.address for w in active} == {"A", "C"}


def test_list_all_wallets(storage):
    storage.upsert_wallet("A", status="active")
    storage.upsert_wallet("B", status="idle")
    assert {w.address for w in storage.list_all_wallets()} == {"A", "B"}


def test_exchange_label_add_and_get_all(storage):
    storage.add_exchange_label("EX1", "Binance Hot Wallet")
    labels = storage.get_all_exchange_labels()
    assert labels == {"EX1": "Binance Hot Wallet"}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_storage.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.storage'`

- [ ] **Step 3: Implement `src/storage.py`**

```python
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker


class Base(DeclarativeBase):
    pass


class Wallet(Base):
    __tablename__ = "wallets"
    address: Mapped[str] = mapped_column(String, primary_key=True)
    label: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    last_balance_usd: Mapped[float] = mapped_column(Float, default=0.0)
    status: Mapped[str] = mapped_column(String, default="unknown")
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)


class Screening(Base):
    __tablename__ = "screenings"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    input_wallet_address: Mapped[str] = mapped_column(String)
    root_wallet_address: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))
    status: Mapped[str] = mapped_column(String, default="in_progress")
    is_fallback_root: Mapped[bool] = mapped_column(Boolean, default=False)


class WalletEdge(Base):
    __tablename__ = "wallet_edges"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    screening_id: Mapped[int] = mapped_column(ForeignKey("screenings.id"))
    from_wallet: Mapped[str] = mapped_column(String)
    to_wallet: Mapped[str] = mapped_column(String)
    level: Mapped[int] = mapped_column(Integer)
    total_value_usd: Mapped[float] = mapped_column(Float, default=0.0)
    last_tx_at: Mapped[Optional[str]] = mapped_column(String, nullable=True)


class StatusHistory(Base):
    __tablename__ = "status_history"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    wallet_address: Mapped[str] = mapped_column(ForeignKey("wallets.address"))
    status: Mapped[str] = mapped_column(String)
    recorded_at: Mapped[datetime] = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc))


class ExchangeLabel(Base):
    __tablename__ = "exchange_labels"
    address: Mapped[str] = mapped_column(String, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    source: Mapped[str] = mapped_column(String, default="manual")


class Storage:
    def __init__(self, database_url: str):
        self.engine = create_engine(database_url)
        Base.metadata.create_all(self.engine)
        self.Session = sessionmaker(bind=self.engine)

    def upsert_wallet(
        self,
        address: str,
        label: Optional[str] = None,
        balance_usd: Optional[float] = None,
        status: Optional[str] = None,
        checked_at: Optional[datetime] = None,
    ) -> None:
        with self.Session() as session:
            wallet = session.get(Wallet, address)
            if wallet is None:
                wallet = Wallet(address=address)
                session.add(wallet)
            if label is not None:
                wallet.label = label
            if balance_usd is not None:
                wallet.last_balance_usd = balance_usd
            if status is not None:
                wallet.status = status
            if checked_at is not None:
                wallet.last_checked_at = checked_at
            session.commit()

    def get_wallet(self, address: str) -> Optional[Wallet]:
        with self.Session() as session:
            return session.get(Wallet, address)

    def create_screening(self, input_wallet_address: str) -> int:
        with self.Session() as session:
            screening = Screening(input_wallet_address=input_wallet_address, status="in_progress")
            session.add(screening)
            session.commit()
            return screening.id

    def finish_screening(
        self, screening_id: int, root_wallet_address: str, status: str, is_fallback_root: bool
    ) -> None:
        with self.Session() as session:
            screening = session.get(Screening, screening_id)
            screening.root_wallet_address = root_wallet_address
            screening.status = status
            screening.is_fallback_root = is_fallback_root
            session.commit()

    def get_screening_by_id(self, screening_id: int) -> Optional[Screening]:
        with self.Session() as session:
            return session.get(Screening, screening_id)

    def get_latest_screening_for_wallet(self, address: str) -> Optional[Screening]:
        with self.Session() as session:
            return (
                session.query(Screening)
                .filter(Screening.input_wallet_address == address)
                .order_by(Screening.created_at.desc())
                .first()
            )

    def add_edge(
        self,
        screening_id: int,
        from_wallet: str,
        to_wallet: str,
        level: int,
        total_value_usd: float,
        last_tx_at: Optional[str],
    ) -> None:
        with self.Session() as session:
            session.add(
                WalletEdge(
                    screening_id=screening_id,
                    from_wallet=from_wallet,
                    to_wallet=to_wallet,
                    level=level,
                    total_value_usd=total_value_usd,
                    last_tx_at=last_tx_at,
                )
            )
            session.commit()

    def get_edges_for_screening(self, screening_id: int) -> list[WalletEdge]:
        with self.Session() as session:
            return list(session.query(WalletEdge).filter(WalletEdge.screening_id == screening_id).all())

    def record_status_history(self, wallet_address: str, status: str) -> None:
        with self.Session() as session:
            session.add(StatusHistory(wallet_address=wallet_address, status=status))
            session.commit()

    def get_latest_status(self, wallet_address: str) -> Optional[str]:
        with self.Session() as session:
            entry = (
                session.query(StatusHistory)
                .filter(StatusHistory.wallet_address == wallet_address)
                .order_by(StatusHistory.recorded_at.desc())
                .first()
            )
            return entry.status if entry else None

    def list_wallets_by_status(self, status: str) -> list[Wallet]:
        with self.Session() as session:
            return list(session.query(Wallet).filter(Wallet.status == status).all())

    def list_all_wallets(self) -> list[Wallet]:
        with self.Session() as session:
            return list(session.query(Wallet).all())

    def add_exchange_label(self, address: str, name: str, source: str = "manual") -> None:
        with self.Session() as session:
            label = session.get(ExchangeLabel, address)
            if label is None:
                session.add(ExchangeLabel(address=address, name=name, source=source))
            else:
                label.name = name
                label.source = source
            session.commit()

    def get_all_exchange_labels(self) -> dict[str, str]:
        with self.Session() as session:
            return {row.address: row.name for row in session.query(ExchangeLabel).all()}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_storage.py -v`
Expected: PASS (11 tests)

- [ ] **Step 5: Commit**

```bash
git add src/storage.py tests/test_storage.py
git commit -m "feat: add SQLAlchemy storage layer for wallets/screenings/edges/status"
```

---

### Task 6: Idle/Active Classifier

**Files:**
- Create: `src/classifier.py`
- Test: `tests/test_classifier.py`

**Interfaces:**
- Produces: `classify_status(total_usd_value: float, idle_threshold_usd: float) -> str` (returns `"idle"` or `"active"`).

- [ ] **Step 1: Write the failing test**

Create `tests/test_classifier.py`:
```python
from src.classifier import classify_status


def test_classify_status_idle_when_below_threshold():
    assert classify_status(2.0, idle_threshold_usd=5.0) == "idle"


def test_classify_status_idle_when_zero():
    assert classify_status(0.0, idle_threshold_usd=5.0) == "idle"


def test_classify_status_active_when_above_threshold():
    assert classify_status(10.0, idle_threshold_usd=5.0) == "active"


def test_classify_status_active_at_exact_threshold():
    assert classify_status(5.0, idle_threshold_usd=5.0) == "active"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_classifier.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.classifier'`

- [ ] **Step 3: Implement `src/classifier.py`**

```python
def classify_status(total_usd_value: float, idle_threshold_usd: float) -> str:
    return "idle" if total_usd_value < idle_threshold_usd else "active"
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_classifier.py -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add src/classifier.py tests/test_classifier.py
git commit -m "feat: add idle/active wallet classifier"
```

---

### Task 7: Tracer — Backward Trace (Fase 1)

**Files:**
- Create: `src/tracer.py`
- Test: `tests/test_tracer.py`

**Interfaces:**
- Consumes: `Transfer` from `src/models.py` (Task 2). A "client" duck-typed object exposing `get_incoming_transfers(address, limit=20) -> list[Transfer]` (matches `SolscanClient` from Task 4). A `label_lookup: Callable[[str], str | None]` callable (matches `exchange_labels.lookup_label` usage pattern from Task 3, composed by the caller).
- Produces: `BackwardTraceResult(root_address: str, path: list[str], is_fallback: bool, edge_values_usd: list[float], edge_last_tx: list[str])`, `trace_backward(input_address, client, label_lookup, max_hops, dust_threshold_usd) -> BackwardTraceResult`.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_tracer.py`:
```python
from src.models import Transfer
from src.tracer import trace_backward


class FakeIncomingClient:
    def __init__(self, incoming_by_address):
        self.incoming_by_address = incoming_by_address

    def get_incoming_transfers(self, address, limit=20):
        return self.incoming_by_address.get(address, [])


def make_transfer(from_address, to_address, usd_value, tx_time="2026-01-01T00:00:00Z"):
    return Transfer(
        from_address=from_address, to_address=to_address, token_mint=None,
        amount=usd_value, usd_value=usd_value, tx_time=tx_time, tx_signature="sig",
    )


def test_trace_backward_stops_at_labeled_exchange():
    client = FakeIncomingClient({"INPUT": [make_transfer("EXCHANGE", "INPUT", 1000.0)]})
    labels = {"EXCHANGE": "Binance"}
    result = trace_backward("INPUT", client, lambda a: labels.get(a), max_hops=8, dust_threshold_usd=1.0)
    assert result.root_address == "EXCHANGE"
    assert result.path == ["INPUT", "EXCHANGE"]
    assert result.is_fallback is False
    assert result.edge_values_usd == [1000.0]


def test_trace_backward_stops_when_no_incoming_history():
    client = FakeIncomingClient({"INPUT": []})
    result = trace_backward("INPUT", client, lambda a: None, max_hops=8, dust_threshold_usd=1.0)
    assert result.root_address == "INPUT"
    assert result.path == ["INPUT"]
    assert result.is_fallback is False


def test_trace_backward_follows_single_biggest_sender():
    client = FakeIncomingClient({
        "INPUT": [make_transfer("SMALL_SENDER", "INPUT", 10.0), make_transfer("BIG_SENDER", "INPUT", 500.0)],
        "BIG_SENDER": [],
    })
    result = trace_backward("INPUT", client, lambda a: None, max_hops=8, dust_threshold_usd=1.0)
    assert result.path == ["INPUT", "BIG_SENDER"]
    assert result.root_address == "BIG_SENDER"


def test_trace_backward_ignores_dust_transfers():
    client = FakeIncomingClient({"INPUT": [make_transfer("DUST_SENDER", "INPUT", 0.5)]})
    result = trace_backward("INPUT", client, lambda a: None, max_hops=8, dust_threshold_usd=1.0)
    assert result.root_address == "INPUT"
    assert result.path == ["INPUT"]


def test_trace_backward_hits_max_hop_fallback():
    client = FakeIncomingClient({f"W{i}": [make_transfer(f"W{i + 1}", f"W{i}", 100.0)] for i in range(10)})
    result = trace_backward("W0", client, lambda a: None, max_hops=3, dust_threshold_usd=1.0)
    assert result.is_fallback is True
    assert result.path == ["W0", "W1", "W2", "W3"]
    assert result.root_address == "W3"


def test_trace_backward_detects_cycle():
    client = FakeIncomingClient({
        "A": [make_transfer("B", "A", 100.0)],
        "B": [make_transfer("A", "B", 100.0)],
    })
    result = trace_backward("A", client, lambda a: None, max_hops=8, dust_threshold_usd=1.0)
    assert result.is_fallback is True
    assert result.path == ["A", "B"]
    assert result.root_address == "B"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_tracer.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.tracer'`

- [ ] **Step 3: Implement backward trace in `src/tracer.py`**

```python
from dataclasses import dataclass, field
from typing import Callable, Optional

LabelLookup = Callable[[str], Optional[str]]


@dataclass
class BackwardTraceResult:
    root_address: str
    path: list[str]
    is_fallback: bool
    edge_values_usd: list[float] = field(default_factory=list)
    edge_last_tx: list[str] = field(default_factory=list)


def trace_backward(
    input_address: str,
    client,
    label_lookup: LabelLookup,
    max_hops: int,
    dust_threshold_usd: float,
) -> BackwardTraceResult:
    visited = {input_address}
    path = [input_address]
    edge_values_usd: list[float] = []
    edge_last_tx: list[str] = []
    current = input_address

    for _ in range(max_hops):
        if label_lookup(current) is not None:
            return BackwardTraceResult(current, path, False, edge_values_usd, edge_last_tx)

        transfers = client.get_incoming_transfers(current)
        significant = [t for t in transfers if t.usd_value >= dust_threshold_usd]
        if not significant:
            return BackwardTraceResult(current, path, False, edge_values_usd, edge_last_tx)

        biggest = max(significant, key=lambda t: t.usd_value)

        if biggest.from_address in visited:
            return BackwardTraceResult(current, path, True, edge_values_usd, edge_last_tx)

        visited.add(biggest.from_address)
        path.append(biggest.from_address)
        edge_values_usd.append(biggest.usd_value)
        edge_last_tx.append(biggest.tx_time)
        current = biggest.from_address

    return BackwardTraceResult(current, path, True, edge_values_usd, edge_last_tx)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_tracer.py -v`
Expected: PASS (6 tests)

- [ ] **Step 5: Commit**

```bash
git add src/tracer.py tests/test_tracer.py
git commit -m "feat: add backward trace (Fase 1) to find root wallet"
```

---

### Task 8: Tracer — Forward Trace (Fase 2) + Merge

**Files:**
- Modify: `src/tracer.py`
- Modify: `tests/test_tracer.py`

**Interfaces:**
- Consumes: `BackwardTraceResult`, `trace_backward` from Task 7. A client duck-typed object also exposing `get_outgoing_transfers(address, limit=20) -> list[Transfer]`.
- Produces: `TraceEdgeResult(from_wallet: str, to_wallet: str, level: int, total_value_usd: float, last_tx_at: str)`, `TraceResult(root_address: str, is_fallback_root: bool, node_levels: dict[str, int], edges: list[TraceEdgeResult])`, `trace_forward(root_address, client, top_n, max_forward_level, dust_threshold_usd) -> tuple[dict[str, int], list[TraceEdgeResult]]`, `trace_wallet(input_address, client, label_lookup, top_n, max_backward_hops, max_forward_level, dust_threshold_usd) -> TraceResult`. This is what `bot.py` (Tasks 9-11) calls to run a full screening.

- [ ] **Step 1: Add failing tests for forward trace and full trace_wallet**

Append to `tests/test_tracer.py`:
```python
from src.tracer import TraceEdgeResult, TraceResult, trace_forward, trace_wallet


class FakeFullClient:
    def __init__(self, incoming=None, outgoing=None):
        self.incoming = incoming or {}
        self.outgoing = outgoing or {}

    def get_incoming_transfers(self, address, limit=20):
        return self.incoming.get(address, [])

    def get_outgoing_transfers(self, address, limit=20):
        return self.outgoing.get(address, [])


def test_trace_forward_builds_levels_from_root():
    client = FakeFullClient(outgoing={
        "ROOT": [make_transfer("ROOT", "CHILD_A", 1000.0), make_transfer("ROOT", "CHILD_B", 10.0)],
        "CHILD_A": [make_transfer("CHILD_A", "GRANDCHILD", 200.0)],
    })
    node_levels, edges = trace_forward("ROOT", client, top_n=5, max_forward_level=5, dust_threshold_usd=1.0)
    assert node_levels["ROOT"] == 0
    assert node_levels["CHILD_A"] == 1
    assert node_levels["CHILD_B"] == 1
    assert node_levels["GRANDCHILD"] == 2


def test_trace_forward_respects_top_n():
    client = FakeFullClient(outgoing={
        "ROOT": [make_transfer("ROOT", f"CHILD{i}", 100.0 - i) for i in range(10)],
    })
    node_levels, edges = trace_forward("ROOT", client, top_n=3, max_forward_level=5, dust_threshold_usd=1.0)
    level1_nodes = {addr for addr, lvl in node_levels.items() if lvl == 1}
    assert level1_nodes == {"CHILD0", "CHILD1", "CHILD2"}


def test_trace_forward_buckets_beyond_max_level_as_catch_all():
    client = FakeFullClient(outgoing={
        "ROOT": [make_transfer("ROOT", "L1", 100.0)],
        "L1": [make_transfer("L1", "L2", 100.0)],
        "L2": [make_transfer("L2", "L3", 100.0)],
        "L3": [make_transfer("L3", "L4", 100.0)],
        "L4": [make_transfer("L4", "L5", 100.0)],
        "L5": [make_transfer("L5", "L6", 100.0)],
        "L6": [make_transfer("L6", "L7_SHOULD_NOT_APPEAR", 100.0)],
    })
    node_levels, edges = trace_forward("ROOT", client, top_n=5, max_forward_level=5, dust_threshold_usd=1.0)
    assert node_levels["L5"] == 5
    assert node_levels["L6"] == 6
    assert "L7_SHOULD_NOT_APPEAR" not in node_levels


def test_trace_forward_does_not_reexpand_already_visited_wallet():
    client = FakeFullClient(outgoing={
        "ROOT": [make_transfer("ROOT", "A", 100.0), make_transfer("ROOT", "B", 90.0)],
        "A": [make_transfer("A", "SHARED", 50.0)],
        "B": [make_transfer("B", "SHARED", 50.0)],
        "SHARED": [make_transfer("SHARED", "ONLY_ONCE", 10.0)],
    })
    node_levels, edges = trace_forward("ROOT", client, top_n=5, max_forward_level=5, dust_threshold_usd=1.0)
    assert node_levels["SHARED"] == 2
    incoming_to_shared = [e for e in edges if e.to_wallet == "SHARED"]
    assert len(incoming_to_shared) == 2  # both A->SHARED and B->SHARED recorded
    outgoing_from_shared = [e for e in edges if e.from_wallet == "SHARED"]
    assert len(outgoing_from_shared) == 1  # only expanded once


def test_trace_wallet_merges_backward_path_into_tree():
    client = FakeFullClient(
        incoming={
            "INPUT": [make_transfer("MID", "INPUT", 300.0)],
            "MID": [make_transfer("EXCHANGE", "MID", 900.0)],
        },
        outgoing={
            "EXCHANGE": [make_transfer("EXCHANGE", "OTHER_CHILD", 500.0)],
        },
    )
    labels = {"EXCHANGE": "Binance"}
    result = trace_wallet(
        "INPUT", client, lambda a: labels.get(a),
        top_n=5, max_backward_hops=8, max_forward_level=5, dust_threshold_usd=1.0,
    )
    assert isinstance(result, TraceResult)
    assert result.root_address == "EXCHANGE"
    assert result.is_fallback_root is False
    assert result.node_levels["EXCHANGE"] == 0
    assert result.node_levels["MID"] == 1
    assert result.node_levels["INPUT"] == 2
    assert result.node_levels["OTHER_CHILD"] == 1
    assert any(e.from_wallet == "EXCHANGE" and e.to_wallet == "MID" for e in result.edges)
    assert any(e.from_wallet == "MID" and e.to_wallet == "INPUT" for e in result.edges)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_tracer.py -v`
Expected: FAIL with `ImportError: cannot import name 'TraceEdgeResult' from 'src.tracer'`

- [ ] **Step 3: Add forward trace, merge, and trace_wallet to `src/tracer.py`**

Append to `src/tracer.py`:
```python
@dataclass
class TraceEdgeResult:
    from_wallet: str
    to_wallet: str
    level: int
    total_value_usd: float
    last_tx_at: str


@dataclass
class TraceResult:
    root_address: str
    is_fallback_root: bool
    node_levels: dict[str, int]
    edges: list[TraceEdgeResult]


def _top_n_counterparties(transfers, top_n: int, address_field: str):
    totals: dict[str, float] = {}
    last_tx: dict[str, str] = {}
    for t in transfers:
        counterparty = getattr(t, address_field)
        totals[counterparty] = totals.get(counterparty, 0.0) + t.usd_value
        if counterparty not in last_tx or t.tx_time > last_tx[counterparty]:
            last_tx[counterparty] = t.tx_time
    ranked = sorted(totals.items(), key=lambda kv: kv[1], reverse=True)
    return [(address, value, last_tx[address]) for address, value in ranked[:top_n]]


def trace_forward(
    root_address: str,
    client,
    top_n: int,
    max_forward_level: int,
    dust_threshold_usd: float,
) -> tuple[dict[str, int], list[TraceEdgeResult]]:
    node_levels: dict[str, int] = {root_address: 0}
    edges: list[TraceEdgeResult] = []
    frontier = [root_address]
    level = 1

    while frontier and level <= max_forward_level:
        next_frontier = []
        for wallet in frontier:
            transfers = client.get_outgoing_transfers(wallet)
            significant = [t for t in transfers if t.usd_value >= dust_threshold_usd]
            for address, value, last_tx_at in _top_n_counterparties(significant, top_n, "to_address"):
                if address not in node_levels:
                    node_levels[address] = level
                    next_frontier.append(address)
                edges.append(TraceEdgeResult(wallet, address, node_levels[address], value, last_tx_at))
        frontier = next_frontier
        level += 1

    # One more expansion from the deepest explicit-level frontier, bucketed as
    # the catch-all level (max_forward_level + 1). Not expanded any further.
    catch_all_level = max_forward_level + 1
    for wallet in frontier:
        transfers = client.get_outgoing_transfers(wallet)
        significant = [t for t in transfers if t.usd_value >= dust_threshold_usd]
        for address, value, last_tx_at in _top_n_counterparties(significant, top_n, "to_address"):
            if address not in node_levels:
                node_levels[address] = catch_all_level
            edges.append(TraceEdgeResult(wallet, address, node_levels[address], value, last_tx_at))

    return node_levels, edges


def _merge_backward_path(
    node_levels: dict[str, int],
    edges: list[TraceEdgeResult],
    backward_result: BackwardTraceResult,
    max_forward_level: int,
) -> tuple[dict[str, int], list[TraceEdgeResult]]:
    chain = backward_result.path  # [input, ..., root]
    chain_length = len(chain)
    catch_all_level = max_forward_level + 1

    for index, address in enumerate(chain):
        hop_from_root = chain_length - 1 - index
        level = min(hop_from_root, catch_all_level)
        if address not in node_levels or level < node_levels[address]:
            node_levels[address] = level

    for index in range(chain_length - 1):
        child = chain[index]
        parent = chain[index + 1]
        already_recorded = any(e.from_wallet == parent and e.to_wallet == child for e in edges)
        if not already_recorded:
            edges.append(
                TraceEdgeResult(
                    parent, child, node_levels[child],
                    backward_result.edge_values_usd[index], backward_result.edge_last_tx[index],
                )
            )

    return node_levels, edges


def trace_wallet(
    input_address: str,
    client,
    label_lookup: LabelLookup,
    top_n: int,
    max_backward_hops: int,
    max_forward_level: int,
    dust_threshold_usd: float,
) -> TraceResult:
    backward_result = trace_backward(input_address, client, label_lookup, max_backward_hops, dust_threshold_usd)
    node_levels, edges = trace_forward(
        backward_result.root_address, client, top_n, max_forward_level, dust_threshold_usd
    )
    node_levels, edges = _merge_backward_path(node_levels, edges, backward_result, max_forward_level)
    return TraceResult(
        root_address=backward_result.root_address,
        is_fallback_root=backward_result.is_fallback,
        node_levels=node_levels,
        edges=edges,
    )
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_tracer.py -v`
Expected: PASS (11 tests)

- [ ] **Step 5: Commit**

```bash
git add src/tracer.py tests/test_tracer.py
git commit -m "feat: add forward trace (Fase 2), backward-path merge, and trace_wallet orchestration"
```

---

### Task 9: Telegram Bot — `/screen` Command

**Files:**
- Create: `src/bot.py`
- Test: `tests/test_bot.py`

**Interfaces:**
- Consumes: `Storage` (Task 5), `SolscanClient`/`SolscanAPIError` (Task 4), `Settings` (Task 1), `trace_wallet` (Task 8), `classify_status` (Task 6), `lookup_label` (Task 3).
- Produces: `BotDeps(storage: Storage, client: SolscanClient, settings: Settings)` dataclass, stored at `application.bot_data["deps"]`. `screen_command(update, context)` async handler. `_run_screening(deps: BotDeps, address: str) -> str` (the testable core, wrapped in `asyncio.to_thread` by the handler). Later tasks (10, 11) add more handlers to this same file and reuse `BotDeps`.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_bot.py`:
```python
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.bot import BotDeps, _run_screening, screen_command
from src.config import Settings
from src.models import Transfer, WalletBalance
from src.storage import Storage


def _settings(**overrides):
    base = dict(
        telegram_bot_token="x", telegram_chat_id=1, database_path=":memory:",
        top_n_per_hop=5, max_backward_hops=8, max_forward_level=5,
        idle_threshold_usd=5.0, dust_threshold_usd=1.0,
        scheduler_interval_hours=6, solscan_api_base="https://public-api.solscan.io",
    )
    base.update(overrides)
    return Settings(**base)


def _transfer(src, dst, usd):
    return Transfer(src, dst, None, usd, usd, "2026-01-01T00:00:00Z", "sig")


class FakeClient:
    def __init__(self, incoming=None, outgoing=None, balances=None, labels=None, fail_for=None):
        self.incoming = incoming or {}
        self.outgoing = outgoing or {}
        self.balances = balances or {}
        self.labels = labels or {}
        self.fail_for = fail_for or set()

    def get_incoming_transfers(self, address, limit=20):
        return self.incoming.get(address, [])

    def get_outgoing_transfers(self, address, limit=20):
        return self.outgoing.get(address, [])

    def get_balance(self, address):
        from src.solscan_client import SolscanAPIError
        if address in self.fail_for:
            raise SolscanAPIError("boom")
        return self.balances.get(address, WalletBalance(address, 0.0, [], 0.0))

    def get_account_label(self, address):
        return self.labels.get(address)


@pytest.fixture
def storage(tmp_path):
    return Storage(f"sqlite:///{tmp_path / 'test.db'}")


def test_run_screening_stores_wallets_and_edges(storage):
    client = FakeClient(
        incoming={"INPUT": [_transfer("EXCHANGE", "INPUT", 300.0)]},
        outgoing={"EXCHANGE": [_transfer("EXCHANGE", "SIBLING", 400.0)]},
        balances={
            "INPUT": WalletBalance("INPUT", 0.0, [], 50.0),
            "EXCHANGE": WalletBalance("EXCHANGE", 0.0, [], 0.0),
            "SIBLING": WalletBalance("SIBLING", 0.0, [], 20.0),
        },
        labels={"EXCHANGE": "Binance"},
    )
    deps = BotDeps(storage=storage, client=client, settings=_settings())

    summary = _run_screening(deps, "INPUT")

    assert "EXCHANGE" in summary
    assert storage.get_wallet("INPUT").status == "active"
    assert storage.get_wallet("EXCHANGE").status == "idle"
    screening = storage.get_latest_screening_for_wallet("INPUT")
    assert screening.root_wallet_address == "EXCHANGE"
    assert screening.status == "completed"


def test_run_screening_marks_partial_on_balance_failure(storage):
    client = FakeClient(
        incoming={"INPUT": []},
        outgoing={},
        balances={"INPUT": WalletBalance("INPUT", 0.0, [], 100.0)},
        fail_for={"INPUT"},
    )
    deps = BotDeps(storage=storage, client=client, settings=_settings())

    _run_screening(deps, "INPUT")

    screening = storage.get_latest_screening_for_wallet("INPUT")
    assert screening.status == "partial"
    assert storage.get_wallet("INPUT").status == "unknown"


@pytest.mark.asyncio
async def test_screen_command_replies_with_summary(storage):
    client = FakeClient(
        incoming={"INPUT": []},
        outgoing={},
        balances={"INPUT": WalletBalance("INPUT", 0.0, [], 100.0)},
    )
    deps = BotDeps(storage=storage, client=client, settings=_settings())

    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["INPUT"]
    context.application.bot_data = {"deps": deps}

    await screen_command(update, context)

    assert update.message.reply_text.await_count == 2
    final_message = update.message.reply_text.await_args_list[-1].args[0]
    assert "INPUT" in final_message


@pytest.mark.asyncio
async def test_screen_command_requires_address_argument(storage):
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = []
    context.application.bot_data = {"deps": deps}

    await screen_command(update, context)

    update.message.reply_text.assert_awaited_once()
    assert "Gunakan" in update.message.reply_text.await_args.args[0]


class FailingLookupClient:
    """Simulates an invalid/unknown wallet address: Solscan errors immediately."""

    def get_incoming_transfers(self, address, limit=20):
        from src.solscan_client import SolscanAPIError
        raise SolscanAPIError("Solscan API error 404 on /account/transfer: not found")

    def get_account_label(self, address):
        return None


@pytest.mark.asyncio
async def test_screen_command_reports_error_and_creates_no_screening_for_invalid_wallet(storage):
    deps = BotDeps(storage=storage, client=FailingLookupClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["INVALID_ADDR"]
    context.application.bot_data = {"deps": deps}

    await screen_command(update, context)

    final_message = update.message.reply_text.await_args_list[-1].args[0]
    assert "Gagal mengambil data" in final_message
    assert storage.get_latest_screening_for_wallet("INVALID_ADDR") is None
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_bot.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.bot'`

- [ ] **Step 3: Implement `src/bot.py` (screen command only for now)**

```python
import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone

from src.classifier import classify_status
from src.config import Settings
from src.exchange_labels import lookup_label
from src.solscan_client import SolscanAPIError, SolscanClient
from src.storage import Storage
from src.tracer import trace_wallet


@dataclass
class BotDeps:
    storage: Storage
    client: SolscanClient
    settings: Settings


def _make_label_lookup(deps: BotDeps):
    extra_labels = deps.storage.get_all_exchange_labels()

    def lookup(address: str):
        try:
            solscan_label = deps.client.get_account_label(address)
        except SolscanAPIError:
            solscan_label = None
        return lookup_label(address, solscan_label=solscan_label, extra_labels=extra_labels)

    return lookup


def _run_screening(deps: BotDeps, address: str) -> str:
    label_lookup = _make_label_lookup(deps)
    result = trace_wallet(
        address,
        deps.client,
        label_lookup,
        top_n=deps.settings.top_n_per_hop,
        max_backward_hops=deps.settings.max_backward_hops,
        max_forward_level=deps.settings.max_forward_level,
        dust_threshold_usd=deps.settings.dust_threshold_usd,
    )

    screening_id = deps.storage.create_screening(address)

    idle_count = 0
    active_count = 0
    any_failure = False

    for wallet_address in result.node_levels:
        try:
            balance = deps.client.get_balance(wallet_address)
        except SolscanAPIError:
            deps.storage.upsert_wallet(wallet_address, status="unknown")
            any_failure = True
            continue
        status = classify_status(balance.total_usd_value, deps.settings.idle_threshold_usd)
        deps.storage.upsert_wallet(
            wallet_address, balance_usd=balance.total_usd_value, status=status,
            checked_at=datetime.now(timezone.utc),
        )
        deps.storage.record_status_history(wallet_address, status)
        if status == "idle":
            idle_count += 1
        else:
            active_count += 1

    for edge in result.edges:
        deps.storage.add_edge(
            screening_id, edge.from_wallet, edge.to_wallet, edge.level, edge.total_value_usd, edge.last_tx_at
        )

    screening_status = "partial" if any_failure else "completed"
    deps.storage.finish_screening(screening_id, result.root_address, screening_status, result.is_fallback_root)

    root_note = " (root fallback, bukan root natural)" if result.is_fallback_root else ""
    lines = [
        f"Screening selesai untuk {address}",
        f"Root ditemukan: {result.root_address}{root_note}",
        f"Total wallet ditemukan: {len(result.node_levels)}",
        f"Aktif: {active_count}, Idle: {idle_count}",
    ]
    if any_failure:
        lines.append("Catatan: beberapa wallet gagal dicek (rate limit/error), status ditandai 'unknown'.")
    return "\n".join(lines)


async def screen_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    if not context.args:
        await update.message.reply_text("Gunakan: /screen <wallet_address>")
        return
    address = context.args[0]

    await update.message.reply_text(f"Memulai screening untuk {address}, mohon tunggu...")

    try:
        summary = await asyncio.to_thread(_run_screening, deps, address)
    except SolscanAPIError as exc:
        await update.message.reply_text(f"Gagal mengambil data dari Solscan: {exc}")
        return

    await update.message.reply_text(summary)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_bot.py -v`
Expected: PASS (6 tests)

- [ ] **Step 5: Commit**

```bash
git add src/bot.py tests/test_bot.py
git commit -m "feat: add /screen Telegram command running the full trace pipeline"
```

---

### Task 10: Telegram Bot — `/tree`, `/status`, `/rescan`

**Files:**
- Modify: `src/bot.py`
- Modify: `tests/test_bot.py`

**Interfaces:**
- Consumes: `Storage.get_screening_by_id`, `Storage.get_latest_screening_for_wallet`, `Storage.get_edges_for_screening`, `Storage.get_wallet`, `Storage.upsert_wallet`, `Storage.record_status_history` (all from Task 5). `Screening` type from `src/storage.py` (for type reference only — no direct DB session usage in `bot.py`).
- Produces: `tree_command`, `status_command`, `rescan_command` async handlers, added to the same command set as `screen_command`.

- [ ] **Step 1: Add failing tests**

Append to `tests/test_bot.py`:
```python
from src.bot import rescan_command, status_command, tree_command


@pytest.mark.asyncio
async def test_tree_command_by_address(storage):
    client = FakeClient(
        incoming={"INPUT": []},
        outgoing={},
        balances={"INPUT": WalletBalance("INPUT", 0.0, [], 100.0)},
    )
    deps = BotDeps(storage=storage, client=client, settings=_settings())
    _run_screening(deps, "INPUT")

    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["INPUT"]
    context.application.bot_data = {"deps": deps}

    await tree_command(update, context)

    update.message.reply_text.assert_awaited_once()
    text = update.message.reply_text.await_args.args[0]
    assert "Root: INPUT" in text


@pytest.mark.asyncio
async def test_tree_command_unknown_wallet_replies_not_found(storage):
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["NEVER_SCREENED"]
    context.application.bot_data = {"deps": deps}

    await tree_command(update, context)

    text = update.message.reply_text.await_args.args[0]
    assert "Tidak ditemukan" in text


@pytest.mark.asyncio
async def test_status_command_reports_known_wallet(storage):
    storage.upsert_wallet("W1", balance_usd=42.0, status="active")
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["W1"]
    context.application.bot_data = {"deps": deps}

    await status_command(update, context)

    text = update.message.reply_text.await_args.args[0]
    assert "active" in text
    assert "42.00" in text


@pytest.mark.asyncio
async def test_rescan_command_updates_status(storage):
    storage.upsert_wallet("W1", balance_usd=0.0, status="idle")
    client = FakeClient(balances={"W1": WalletBalance("W1", 0.0, [], 99.0)})
    deps = BotDeps(storage=storage, client=client, settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["W1"]
    context.application.bot_data = {"deps": deps}

    await rescan_command(update, context)

    assert storage.get_wallet("W1").status == "active"
    text = update.message.reply_text.await_args.args[0]
    assert "active" in text
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_bot.py -v`
Expected: FAIL with `ImportError: cannot import name 'tree_command' from 'src.bot'`

- [ ] **Step 3: Add the three handlers to `src/bot.py`**

Append to `src/bot.py`:
```python
from src.storage import Screening


def _format_tree(storage: Storage, screening: Screening) -> str:
    edges = storage.get_edges_for_screening(screening.id)
    by_level: dict[int, set[str]] = {0: {screening.root_wallet_address}}
    for edge in edges:
        by_level.setdefault(edge.level, set()).add(edge.to_wallet)

    lines = [f"Root: {screening.root_wallet_address}"]
    for level in sorted(by_level):
        if level == 0:
            continue
        label = f"Level {level}" if level <= 5 else "Level 6+"
        addresses = ", ".join(sorted(by_level[level]))
        lines.append(f"{label}: {addresses}")
    return "\n".join(lines)


async def tree_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    if not context.args:
        await update.message.reply_text("Gunakan: /tree <wallet_address atau screening_id>")
        return
    arg = context.args[0]

    def _lookup():
        if arg.isdigit():
            return deps.storage.get_screening_by_id(int(arg))
        return deps.storage.get_latest_screening_for_wallet(arg)

    screening = await asyncio.to_thread(_lookup)
    if screening is None or screening.root_wallet_address is None:
        await update.message.reply_text(f"Tidak ditemukan hasil screening untuk {arg}")
        return

    text = await asyncio.to_thread(_format_tree, deps.storage, screening)
    await update.message.reply_text(text)


async def status_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    if not context.args:
        await update.message.reply_text("Gunakan: /status <wallet_address>")
        return
    address = context.args[0]
    wallet = await asyncio.to_thread(deps.storage.get_wallet, address)
    if wallet is None:
        await update.message.reply_text(f"Wallet {address} belum pernah discreening.")
        return
    checked = wallet.last_checked_at.isoformat() if wallet.last_checked_at else "belum pernah"
    await update.message.reply_text(
        f"{address}\nStatus: {wallet.status}\nSaldo: ${wallet.last_balance_usd:.2f}\nTerakhir dicek: {checked}"
    )


def _rescan(deps: BotDeps, address: str) -> str:
    try:
        balance = deps.client.get_balance(address)
    except SolscanAPIError as exc:
        return f"Gagal mengambil data untuk {address}: {exc}"
    status = classify_status(balance.total_usd_value, deps.settings.idle_threshold_usd)
    deps.storage.upsert_wallet(
        address, balance_usd=balance.total_usd_value, status=status, checked_at=datetime.now(timezone.utc)
    )
    deps.storage.record_status_history(address, status)
    return f"{address} dicek ulang.\nStatus: {status}\nSaldo: ${balance.total_usd_value:.2f}"


async def rescan_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    if not context.args:
        await update.message.reply_text("Gunakan: /rescan <wallet_address>")
        return
    address = context.args[0]
    result_text = await asyncio.to_thread(_rescan, deps, address)
    await update.message.reply_text(result_text)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_bot.py -v`
Expected: PASS (10 tests)

- [ ] **Step 5: Commit**

```bash
git add src/bot.py tests/test_bot.py
git commit -m "feat: add /tree, /status, /rescan Telegram commands"
```

---

### Task 11: Telegram Bot — `/list_active`, `/list_idle`, `/add_exchange_label`

**Files:**
- Modify: `src/bot.py`
- Modify: `tests/test_bot.py`

**Interfaces:**
- Consumes: `Storage.list_wallets_by_status`, `Storage.add_exchange_label` (Task 5).
- Produces: `list_active_command`, `list_idle_command`, `add_exchange_label_command` async handlers.

- [ ] **Step 1: Add failing tests**

Append to `tests/test_bot.py`:
```python
from src.bot import add_exchange_label_command, list_active_command, list_idle_command


@pytest.mark.asyncio
async def test_list_active_command_lists_active_wallets(storage):
    storage.upsert_wallet("A", balance_usd=10.0, status="active")
    storage.upsert_wallet("B", balance_usd=0.0, status="idle")
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.application.bot_data = {"deps": deps}

    await list_active_command(update, context)

    text = update.message.reply_text.await_args.args[0]
    assert "A" in text
    assert "B" not in text


@pytest.mark.asyncio
async def test_list_active_command_handles_empty_list(storage):
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.application.bot_data = {"deps": deps}

    await list_active_command(update, context)

    text = update.message.reply_text.await_args.args[0]
    assert "Belum ada" in text


@pytest.mark.asyncio
async def test_list_idle_command_lists_idle_wallets(storage):
    storage.upsert_wallet("A", balance_usd=10.0, status="active")
    storage.upsert_wallet("B", balance_usd=0.0, status="idle")
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.application.bot_data = {"deps": deps}

    await list_idle_command(update, context)

    text = update.message.reply_text.await_args.args[0]
    assert "B" in text
    assert "A" not in text


@pytest.mark.asyncio
async def test_add_exchange_label_command_stores_label(storage):
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["EX1", "Binance", "Hot", "Wallet"]
    context.application.bot_data = {"deps": deps}

    await add_exchange_label_command(update, context)

    assert storage.get_all_exchange_labels() == {"EX1": "Binance Hot Wallet"}
    text = update.message.reply_text.await_args.args[0]
    assert "EX1" in text


@pytest.mark.asyncio
async def test_add_exchange_label_command_requires_two_args(storage):
    deps = BotDeps(storage=storage, client=FakeClient(), settings=_settings())
    update = MagicMock()
    update.message.reply_text = AsyncMock()
    context = MagicMock()
    context.args = ["EX1"]
    context.application.bot_data = {"deps": deps}

    await add_exchange_label_command(update, context)

    text = update.message.reply_text.await_args.args[0]
    assert "Gunakan" in text
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_bot.py -v`
Expected: FAIL with `ImportError: cannot import name 'list_active_command' from 'src.bot'`

- [ ] **Step 3: Add the three handlers to `src/bot.py`**

Append to `src/bot.py`:
```python
async def list_active_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    wallets = await asyncio.to_thread(deps.storage.list_wallets_by_status, "active")
    if not wallets:
        await update.message.reply_text("Belum ada wallet aktif tersimpan.")
        return
    lines = [f"{w.address} (${w.last_balance_usd:.2f})" for w in wallets]
    await update.message.reply_text("Wallet aktif:\n" + "\n".join(lines))


async def list_idle_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    wallets = await asyncio.to_thread(deps.storage.list_wallets_by_status, "idle")
    if not wallets:
        await update.message.reply_text("Belum ada wallet idle tersimpan.")
        return
    lines = [f"{w.address} (${w.last_balance_usd:.2f})" for w in wallets]
    await update.message.reply_text("Wallet idle:\n" + "\n".join(lines))


async def add_exchange_label_command(update, context) -> None:
    deps: BotDeps = context.application.bot_data["deps"]
    if len(context.args) < 2:
        await update.message.reply_text("Gunakan: /add_exchange_label <address> <nama>")
        return
    address = context.args[0]
    name = " ".join(context.args[1:])
    await asyncio.to_thread(deps.storage.add_exchange_label, address, name)
    await update.message.reply_text(f"Label ditambahkan: {address} = {name}")
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_bot.py -v`
Expected: PASS (15 tests)

- [ ] **Step 5: Commit**

```bash
git add src/bot.py tests/test_bot.py
git commit -m "feat: add /list_active, /list_idle, /add_exchange_label Telegram commands"
```

---

### Task 12: Scheduler — Periodic Status Check & Notification

**Files:**
- Create: `src/scheduler.py`
- Test: `tests/test_scheduler.py`

**Interfaces:**
- Consumes: `BotDeps` (Task 9), `classify_status` (Task 6), `SolscanAPIError` (Task 4). A PTB `Application`-like object exposing `bot.send_message(chat_id, text)` (async).
- Produces: `check_all_wallets_and_notify(deps: BotDeps, application) -> None`, `start_scheduler(deps: BotDeps, application) -> AsyncIOScheduler`. `main.py` (Task 13) calls `start_scheduler` from the bot's `post_init` hook.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_scheduler.py`:
```python
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.bot import BotDeps
from src.config import Settings
from src.models import WalletBalance
from src.scheduler import check_all_wallets_and_notify
from src.storage import Storage


def _settings():
    return Settings(
        telegram_bot_token="x", telegram_chat_id=42, database_path=":memory:",
        top_n_per_hop=5, max_backward_hops=8, max_forward_level=5,
        idle_threshold_usd=5.0, dust_threshold_usd=1.0,
        scheduler_interval_hours=6, solscan_api_base="https://public-api.solscan.io",
    )


class FakeClient:
    def __init__(self, balances):
        self.balances = balances

    def get_balance(self, address):
        return self.balances[address]


@pytest.fixture
def storage(tmp_path):
    return Storage(f"sqlite:///{tmp_path / 'test.db'}")


@pytest.mark.asyncio
async def test_notifies_when_status_changes(storage):
    storage.upsert_wallet("W1", status="idle")
    storage.record_status_history("W1", "idle")
    client = FakeClient({"W1": WalletBalance("W1", 0.0, [], 100.0)})
    deps = BotDeps(storage=storage, client=client, settings=_settings())
    application = MagicMock()
    application.bot.send_message = AsyncMock()

    await check_all_wallets_and_notify(deps, application)

    application.bot.send_message.assert_awaited_once()
    call_kwargs = application.bot.send_message.await_args.kwargs
    assert call_kwargs["chat_id"] == 42
    assert "idle -> active" in call_kwargs["text"]
    assert storage.get_wallet("W1").status == "active"


@pytest.mark.asyncio
async def test_no_notification_when_status_unchanged(storage):
    storage.upsert_wallet("W1", status="active")
    storage.record_status_history("W1", "active")
    client = FakeClient({"W1": WalletBalance("W1", 0.0, [], 100.0)})
    deps = BotDeps(storage=storage, client=client, settings=_settings())
    application = MagicMock()
    application.bot.send_message = AsyncMock()

    await check_all_wallets_and_notify(deps, application)

    application.bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_notification_on_first_check_without_history(storage):
    storage.upsert_wallet("W1", status="unknown")
    client = FakeClient({"W1": WalletBalance("W1", 0.0, [], 100.0)})
    deps = BotDeps(storage=storage, client=client, settings=_settings())
    application = MagicMock()
    application.bot.send_message = AsyncMock()

    await check_all_wallets_and_notify(deps, application)

    application.bot.send_message.assert_not_awaited()
    assert storage.get_latest_status("W1") == "active"  # still recorded, just not notified


@pytest.mark.asyncio
async def test_skips_wallet_on_balance_fetch_failure(storage):
    from src.solscan_client import SolscanAPIError

    class FailingClient:
        def get_balance(self, address):
            raise SolscanAPIError("boom")

    storage.upsert_wallet("W1", status="idle")
    deps = BotDeps(storage=storage, client=FailingClient(), settings=_settings())
    application = MagicMock()
    application.bot.send_message = AsyncMock()

    await check_all_wallets_and_notify(deps, application)

    application.bot.send_message.assert_not_awaited()
    assert storage.get_wallet("W1").status == "idle"  # unchanged, fetch failed
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/test_scheduler.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.scheduler'`

- [ ] **Step 3: Implement `src/scheduler.py`**

```python
import asyncio
from datetime import datetime, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from src.bot import BotDeps
from src.classifier import classify_status
from src.solscan_client import SolscanAPIError


async def check_all_wallets_and_notify(deps: BotDeps, application) -> None:
    wallets = await asyncio.to_thread(deps.storage.list_all_wallets)

    for wallet in wallets:
        previous_status = await asyncio.to_thread(deps.storage.get_latest_status, wallet.address)

        try:
            balance = await asyncio.to_thread(deps.client.get_balance, wallet.address)
        except SolscanAPIError:
            continue

        new_status = classify_status(balance.total_usd_value, deps.settings.idle_threshold_usd)
        await asyncio.to_thread(
            deps.storage.upsert_wallet,
            wallet.address,
            balance_usd=balance.total_usd_value,
            status=new_status,
            checked_at=datetime.now(timezone.utc),
        )
        await asyncio.to_thread(deps.storage.record_status_history, wallet.address, new_status)

        if previous_status is not None and previous_status != new_status:
            message = (
                f"Perubahan status wallet: {wallet.address}\n"
                f"{previous_status} -> {new_status}\n"
                f"Saldo saat ini: ${balance.total_usd_value:.2f}"
            )
            await application.bot.send_message(chat_id=deps.settings.telegram_chat_id, text=message)


def start_scheduler(deps: BotDeps, application) -> AsyncIOScheduler:
    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        check_all_wallets_and_notify,
        "interval",
        hours=deps.settings.scheduler_interval_hours,
        args=[deps, application],
    )
    scheduler.start()
    return scheduler
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_scheduler.py -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add src/scheduler.py tests/test_scheduler.py
git commit -m "feat: add periodic status-check scheduler with change notifications"
```

---

### Task 13: Main Entrypoint, Deployment Files & README

**Files:**
- Create: `main.py`
- Test: `tests/test_main.py`
- Create: `deploy/wallet-deep-screener.service`
- Create: `README.md`

**Interfaces:**
- Consumes: everything from Tasks 1-12 (`load_settings`, `Storage`, `SolscanClient`, `BotDeps`, all `*_command` handlers, `start_scheduler`).
- Produces: `build_application(settings: Settings, deps: BotDeps) -> Application` (testable wiring), `main() -> None` (real entrypoint, not unit tested — it calls `run_polling()` which blocks forever).

- [ ] **Step 1: Write the failing test**

Create `tests/test_main.py`:
```python
from unittest.mock import MagicMock

from src.bot import BotDeps
from src.config import Settings
from src.storage import Storage


def _settings():
    return Settings(
        telegram_bot_token="123456:fake-token-for-test", telegram_chat_id=1, database_path=":memory:",
        top_n_per_hop=5, max_backward_hops=8, max_forward_level=5,
        idle_threshold_usd=5.0, dust_threshold_usd=1.0,
        scheduler_interval_hours=6, solscan_api_base="https://public-api.solscan.io",
    )


def test_build_application_registers_all_commands(tmp_path):
    from main import build_application

    storage = Storage(f"sqlite:///{tmp_path / 'test.db'}")
    deps = BotDeps(storage=storage, client=MagicMock(), settings=_settings())

    application = build_application(_settings(), deps)

    registered_commands = set()
    for handlers in application.handlers.values():
        for handler in handlers:
            registered_commands.update(handler.commands)

    assert registered_commands == {
        "screen", "tree", "status", "rescan", "list_active", "list_idle", "add_exchange_label",
    }
    assert application.bot_data["deps"] is deps
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_main.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'main'`

- [ ] **Step 3: Implement `main.py`**

```python
import logging

from dotenv import load_dotenv
from telegram.ext import Application, CommandHandler

from src.bot import (
    BotDeps,
    add_exchange_label_command,
    list_active_command,
    list_idle_command,
    rescan_command,
    screen_command,
    status_command,
    tree_command,
)
from src.config import Settings, load_settings
from src.scheduler import start_scheduler
from src.solscan_client import SolscanClient
from src.storage import Storage

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def build_application(settings: Settings, deps: BotDeps) -> Application:
    application = Application.builder().token(settings.telegram_bot_token).build()
    application.bot_data["deps"] = deps

    application.add_handler(CommandHandler("screen", screen_command))
    application.add_handler(CommandHandler("tree", tree_command))
    application.add_handler(CommandHandler("status", status_command))
    application.add_handler(CommandHandler("rescan", rescan_command))
    application.add_handler(CommandHandler("list_active", list_active_command))
    application.add_handler(CommandHandler("list_idle", list_idle_command))
    application.add_handler(CommandHandler("add_exchange_label", add_exchange_label_command))

    async def _on_startup(app: Application) -> None:
        start_scheduler(deps, app)

    application.post_init = _on_startup
    return application


def main() -> None:
    load_dotenv()
    settings = load_settings()

    storage = Storage(f"sqlite:///{settings.database_path}")
    client = SolscanClient(settings.solscan_api_base)
    deps = BotDeps(storage=storage, client=client, settings=settings)

    application = build_application(settings, deps)
    application.run_polling()


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_main.py -v`
Expected: PASS (1 test)

- [ ] **Step 5: Run the full test suite**

Run: `pytest -v`
Expected: PASS (all tests across every module — roughly 60+ tests)

- [ ] **Step 6: Write deployment files**

Create `deploy/wallet-deep-screener.service`:
```ini
[Unit]
Description=Wallet Deep Screener Telegram Bot
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/wallet-deep-screener
EnvironmentFile=/opt/wallet-deep-screener/.env
ExecStart=/opt/wallet-deep-screener/.venv/bin/python main.py
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Create `README.md`:
```markdown
# Wallet Deep Screener

Telegram bot that traces a Solana wallet's funding history back to a root
(exchange or untraceable source), maps the family of wallets funded from
that root into levels 0-6+, and tracks their idle/active status over time.

## Local setup

    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    cp .env.example .env
    # edit .env: set TELEGRAM_BOT_TOKEN (from @BotFather) and TELEGRAM_CHAT_ID
    pytest
    python main.py

## Deploying to a VPS (systemd)

    sudo mkdir -p /opt/wallet-deep-screener
    sudo cp -r . /opt/wallet-deep-screener
    cd /opt/wallet-deep-screener
    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
    cp .env.example .env   # then edit with real values
    sudo cp deploy/wallet-deep-screener.service /etc/systemd/system/
    sudo systemctl daemon-reload
    sudo systemctl enable wallet-deep-screener
    sudo systemctl start wallet-deep-screener
    sudo systemctl status wallet-deep-screener

## Bot commands

- `/screen <address>` - run a full screening (backward trace to root, forward
  trace to build the level tree, store results).
- `/tree <address|screening_id>` - show the level tree from a screening.
- `/status <address>` - show a stored wallet's current idle/active status.
- `/rescan <address>` - force a fresh balance/status check.
- `/list_active`, `/list_idle` - list all stored wallets by status.
- `/add_exchange_label <address> <name>` - manually tag a wallet as a known
  DEX/CEX so future backward traces stop there.

## Configuration

All tunables live in `.env` (see `.env.example`): `TOP_N_PER_HOP`,
`MAX_BACKWARD_HOPS`, `MAX_FORWARD_LEVEL`, `IDLE_THRESHOLD_USD`,
`DUST_THRESHOLD_USD`, `SCHEDULER_INTERVAL_HOURS`.
```

- [ ] **Step 7: Commit**

```bash
git add main.py tests/test_main.py deploy/wallet-deep-screener.service README.md
git commit -m "feat: add main entrypoint, systemd unit, and README"
```

---

### Task 14: Manual End-to-End Verification

**Files:** none (no code changes — this is the spec's required manual verification pass, spec section 13).

**Interfaces:** none — this task exercises the fully wired system built in Tasks 1-13.

- [ ] **Step 1: Obtain a real Telegram bot token and chat ID**

Create a bot via `@BotFather` on Telegram, copy the token into a local `.env` (`cp .env.example .env`). Get your numeric chat ID (e.g. message `@userinfobot`).

- [ ] **Step 2: Pick 1-2 real Solana wallet addresses to screen**

Pick addresses you can sanity-check manually on solscan.io (e.g. a wallet you know receives funds from a specific exchange).

- [ ] **Step 3: Run the bot locally**

Run: `source .venv/bin/activate && python main.py`
Expected: log line indicating the bot started polling, no exceptions.

- [ ] **Step 4: Send `/screen <address>` from Telegram and inspect the result**

Expected: bot replies with a "Memulai screening..." message, then (after some time — this can take minutes due to sequential rate-limited Solscan calls) a summary with a root address, wallet count, and active/idle counts.

Open the same wallet on solscan.io manually and sanity-check: does the reported root make sense (e.g. is it actually a known exchange, or does the input wallet genuinely have no incoming history beyond a certain point)? Note any mismatch — it likely means the field-name assumptions from Task 4 Step 1 need adjusting.

- [ ] **Step 5: Verify `/tree`, `/status`, `/list_active`, `/list_idle`**

Run each command against the address just screened and confirm the output matches what was stored (cross-check against the `wallet_screener.db` SQLite file with a tool like `sqlite3 wallet_screener.db "select * from wallets;"` if needed).

- [ ] **Step 6: Verify `/add_exchange_label` changes future root detection**

Pick a wallet that previously became a root by falling back on "no more incoming history" (not a natural exchange), run `/add_exchange_label <that address> <name>`, then `/screen` a wallet whose chain passes through it again and confirm it now stops there immediately with `is_fallback_root = False`.

- [ ] **Step 7: Document findings**

Record in `docs/superpowers/plans/2026-07-23-wallet-deep-screener.md` (this file, as a note under this task) or a follow-up note: any Solscan field-name mismatches found and fixed, any wallets whose results looked wrong and why, and confirmation the scheduler fired at least once (wait for the configured interval, or temporarily lower `SCHEDULER_INTERVAL_HOURS` for the test) and correctly sent zero or more notifications.
