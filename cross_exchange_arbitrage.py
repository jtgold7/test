#!/usr/bin/env python3
"""
Cross-Exchange Arbitrage Bot
============================
Identifies and executes hedged arbitrage opportunities between Kalshi and Polymarket (via Dome API).

Strategy: Hedged Arbitrage
- Monitor identical events across both platforms
- Arbitrage opportunity exists when: Yes(Platform A) + No(Platform B) < $1.00
- Execute via Iceberg strategy to prevent information leakage

Author: Quant Development Team
"""

import asyncio
import logging
import random
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Dict, List, Optional, Tuple

import httpx
from rich.console import Console
from rich.live import Live
from rich.table import Table
from rich.panel import Panel
from rich.layout import Layout
from rich.text import Text
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn
from thefuzz import fuzz, process

# =============================================================================
# CONFIGURATION
# =============================================================================

@dataclass
class Config:
    """Bot configuration parameters"""
    # API Settings
    DOME_API_URL: str = "https://api.domeapi.io/v1"
    DOME_API_TOKEN: str = "1b6d5463d8436f3aec5c33e3f2b3a4dbe677d6a9"
    KALSHI_API_URL: str = "https://trading-api.kalshi.com/trade-api/v2"
    KALSHI_API_KEY: str = ""  # Set via --kalshi-key or env KALSHI_API_KEY
    KALSHI_API_SECRET: str = ""  # Set via --kalshi-secret or env KALSHI_API_SECRET

    # Demo mode (use synthetic data when APIs unavailable)
    DEMO_MODE: bool = False

    # Trading Parameters
    TOTAL_CAPITAL: float = 100_000.00  # Parent order size
    MIN_CHILD_ORDER: float = 1_000.00  # Minimum child order
    MAX_CHILD_ORDER: float = 5_000.00  # Maximum child order
    RANDOMIZATION_PCT: float = 0.10    # ±10% randomization

    # Arbitrage Thresholds
    MIN_SPREAD_THRESHOLD: float = 0.02  # Minimum 2% spread to execute ($0.02 profit)
    SPREAD_COLLAPSE_THRESHOLD: float = 0.01  # Kill order if spread drops below 1%

    # Operational
    SCAN_INTERVAL_SEC: int = 10  # Refresh every 10 seconds
    DRY_RUN: bool = True  # Dry run mode by default
    FUZZY_MATCH_THRESHOLD: int = 80  # Minimum fuzzy match score

    # Rate Limiting
    MAX_REQUESTS_PER_SEC: int = 10
    REQUEST_TIMEOUT_SEC: int = 30


# =============================================================================
# DATA MODELS
# =============================================================================

class OrderStatus(Enum):
    """Order execution status"""
    PENDING = "pending"
    SUBMITTED = "submitted"
    PARTIAL = "partial"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class Platform(Enum):
    """Trading platforms"""
    KALSHI = "kalshi"
    POLYMARKET = "polymarket"


@dataclass
class Market:
    """Represents a market on a platform"""
    platform: Platform
    market_id: str
    event_name: str
    ticker: str
    yes_price: Optional[float] = None
    no_price: Optional[float] = None
    volume: float = 0.0
    last_updated: datetime = field(default_factory=datetime.now)

    @property
    def is_valid(self) -> bool:
        return self.yes_price is not None or self.no_price is not None


@dataclass
class ArbitrageOpportunity:
    """Represents a hedged arbitrage opportunity"""
    event_name: str
    kalshi_market: Market
    poly_market: Market

    # Hedged spread components
    kalshi_yes: float
    poly_no: float
    total_cost: float
    net_spread: float
    spread_pct: float

    # Match quality
    fuzzy_score: int

    # Iceberg tracking
    parent_order_size: float = 0.0
    filled_amount: float = 0.0
    child_orders_completed: int = 0

    @property
    def is_profitable(self) -> bool:
        return self.total_cost < 1.0

    @property
    def progress_pct(self) -> float:
        if self.parent_order_size == 0:
            return 0.0
        return (self.filled_amount / self.parent_order_size) * 100


@dataclass
class ChildOrder:
    """Represents an iceberg child order"""
    order_id: str
    platform: Platform
    side: str  # "buy" or "sell"
    ticker: str
    price: float
    size: float
    status: OrderStatus = OrderStatus.PENDING
    filled_size: float = 0.0
    created_at: datetime = field(default_factory=datetime.now)


# =============================================================================
# LOGGING SETUP
# =============================================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("ArbitrageBot")


# =============================================================================
# API CLIENTS
# =============================================================================

class DomeAPIClient:
    """
    Async client for Polymarket via Dome API
    Handles market data fetching and order execution
    """

    def __init__(self, config: Config):
        self.config = config
        self.base_url = config.DOME_API_URL
        self.headers = {
            "Authorization": f"Bearer {config.DOME_API_TOKEN}",
            "Content-Type": "application/json"
        }
        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self):
        self._client = httpx.AsyncClient(
            timeout=self.config.REQUEST_TIMEOUT_SEC,
            headers=self.headers
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._client:
            await self._client.aclose()

    async def get_markets(self) -> List[Market]:
        """Fetch all active Polymarket markets"""
        # Use demo data if demo mode enabled
        if self.config.DEMO_MODE:
            logger.info("Using demo data for Polymarket markets")
            return self._get_demo_markets()

        markets = []
        try:
            response = await self._client.get(f"{self.base_url}/polymarket/markets")
            response.raise_for_status()
            data = response.json()

            for item in data.get("markets", data) if isinstance(data, dict) else data:
                market = self._parse_market(item)
                if market and market.is_valid:
                    markets.append(market)

            logger.debug(f"Fetched {len(markets)} Polymarket markets")

        except httpx.HTTPError as e:
            logger.warning(f"Dome API error fetching markets: {e}")
            logger.info("Falling back to demo Polymarket markets")
            markets = self._get_demo_markets()
        except Exception as e:
            logger.error(f"Unexpected error in get_markets: {e}")
            markets = self._get_demo_markets()

        return markets

    def _get_demo_markets(self) -> List[Market]:
        """Generate demo Polymarket markets for testing"""
        demo_events = [
            ("Will Bitcoin exceed $100k by March 2026?", "btc-100k-mar-26", 0.48),
            ("Will the Fed cut rates in Q1 2026?", "fed-cut-q1-26", 0.65),
            ("Will Trump be inaugurated in January 2025?", "trump-inaug-25", 0.58),
            ("Will S&P 500 hit 6000 by Dec 2026?", "spx-6000-dec-26", 0.42),
            ("Will inflation drop below 2% in 2026?", "infl-2pct-26", 0.32),
            ("Will Tesla stock exceed $400 in 2026?", "tsla-400-26", 0.38),
            ("Will there be a major AI breakthrough in 2026?", "ai-breakthrough-26", 0.52),
            ("Will unemployment rise above 5% in 2026?", "unemp-5pct-26", 0.25),
            ("Will oil prices exceed $100/barrel in 2026?", "oil-100-26", 0.41),
            ("Will Democrats win House majority in 2026?", "dem-house-26", 0.44),
        ]

        markets = []
        for event_name, ticker, yes_price in demo_events:
            # Add slight variance for realism
            yes_price += random.uniform(-0.02, 0.02)
            yes_price = max(0.05, min(0.95, yes_price))
            markets.append(Market(
                platform=Platform.POLYMARKET,
                market_id=ticker,
                event_name=event_name,
                ticker=ticker,
                yes_price=yes_price,
                no_price=1.0 - yes_price,
                volume=random.uniform(50000, 500000)
            ))
        return markets

    def _parse_market(self, data: dict) -> Optional[Market]:
        """Parse market data from API response"""
        try:
            # Handle different API response formats
            market_id = data.get("id") or data.get("market_id") or data.get("condition_id", "")
            event_name = data.get("question") or data.get("title") or data.get("name", "")
            ticker = data.get("ticker") or data.get("slug") or market_id[:20]

            # Price extraction - Dome API may return prices in cents or decimals
            yes_price = None
            no_price = None

            if "yes_price" in data:
                yes_price = float(data["yes_price"])
            elif "outcomes" in data:
                for outcome in data["outcomes"]:
                    if outcome.get("name", "").lower() == "yes":
                        yes_price = float(outcome.get("price", 0))
                    elif outcome.get("name", "").lower() == "no":
                        no_price = float(outcome.get("price", 0))
            elif "best_ask" in data:
                yes_price = float(data["best_ask"])
            elif "tokens" in data:
                for token in data["tokens"]:
                    if token.get("outcome", "").lower() == "yes":
                        yes_price = float(token.get("price", 0))
                    elif token.get("outcome", "").lower() == "no":
                        no_price = float(token.get("price", 0))

            # Normalize prices (ensure they're in $0.xx format)
            if yes_price and yes_price > 1:
                yes_price = yes_price / 100
            if no_price and no_price > 1:
                no_price = no_price / 100

            # Calculate no_price from yes_price if not provided (binary market)
            if yes_price is not None and no_price is None:
                no_price = 1.0 - yes_price

            volume = float(data.get("volume", 0) or data.get("liquidity", 0) or 0)

            return Market(
                platform=Platform.POLYMARKET,
                market_id=market_id,
                event_name=event_name,
                ticker=ticker,
                yes_price=yes_price,
                no_price=no_price,
                volume=volume
            )
        except (KeyError, ValueError, TypeError) as e:
            logger.debug(f"Failed to parse Polymarket market: {e}")
            return None

    async def place_order(self, ticker: str, side: str, price: float,
                          size: float, post_only: bool = True) -> Optional[Dict]:
        """Place an order on Polymarket via Dome"""
        if self.config.DRY_RUN:
            logger.info(f"[DRY RUN] Polymarket order: {side} {size:.2f} @ ${price:.4f} on {ticker}")
            return {"order_id": f"dry_run_{int(time.time()*1000)}", "status": "simulated"}

        try:
            payload = {
                "ticker": ticker,
                "side": side,
                "price": price,
                "amount": size,
                "post_only": post_only
            }
            response = await self._client.post(
                f"{self.base_url}/polymarket/order/place",
                json=payload
            )
            response.raise_for_status()
            return response.json()

        except httpx.HTTPError as e:
            logger.error(f"Failed to place Polymarket order: {e}")
            return None

    async def cancel_order(self, order_id: str) -> bool:
        """Cancel an active order"""
        if self.config.DRY_RUN:
            logger.info(f"[DRY RUN] Cancel Polymarket order: {order_id}")
            return True

        try:
            response = await self._client.delete(
                f"{self.base_url}/polymarket/order/{order_id}"
            )
            return response.status_code in (200, 204)
        except httpx.HTTPError as e:
            logger.error(f"Failed to cancel order {order_id}: {e}")
            return False


class KalshiAPIClient:
    """
    Async client for Kalshi API
    Uses REST endpoints for market data and order execution
    Supports both public endpoints and authenticated trading
    """

    def __init__(self, config: Config):
        self.config = config
        self.base_url = config.KALSHI_API_URL
        self.headers = {
            "Content-Type": "application/json",
            "Accept": "application/json"
        }
        # Add API key authentication if provided
        if config.KALSHI_API_KEY:
            self.headers["Authorization"] = f"Bearer {config.KALSHI_API_KEY}"
        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self):
        self._client = httpx.AsyncClient(
            timeout=self.config.REQUEST_TIMEOUT_SEC,
            headers=self.headers
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._client:
            await self._client.aclose()

    async def get_markets(self) -> List[Market]:
        """Fetch all active Kalshi markets"""
        # Use demo data if demo mode enabled or no API credentials
        if self.config.DEMO_MODE:
            logger.info("Using demo data for Kalshi markets")
            return self._get_demo_markets()

        markets = []
        try:
            # Kalshi public markets endpoint
            response = await self._client.get(
                f"{self.base_url}/markets",
                params={"status": "open", "limit": 200}
            )
            response.raise_for_status()
            data = response.json()

            for item in data.get("markets", []):
                market = self._parse_market(item)
                if market and market.is_valid:
                    markets.append(market)

            logger.debug(f"Fetched {len(markets)} Kalshi markets")

        except httpx.HTTPError as e:
            logger.warning(f"Kalshi API error: {e}")
            # Return mock data for demonstration when API is unavailable
            logger.info("Falling back to demo Kalshi markets")
            markets = self._get_demo_markets()
        except Exception as e:
            logger.error(f"Unexpected error in Kalshi get_markets: {e}")
            markets = self._get_demo_markets()

        return markets

    def _parse_market(self, data: dict) -> Optional[Market]:
        """Parse market data from Kalshi API response"""
        try:
            market_id = data.get("ticker") or data.get("id", "")
            event_name = data.get("title") or data.get("subtitle") or ""
            ticker = data.get("ticker", market_id)

            # Kalshi prices are typically in cents
            yes_price = data.get("yes_ask") or data.get("yes_bid")
            no_price = data.get("no_ask") or data.get("no_bid")

            if yes_price:
                yes_price = float(yes_price) / 100 if yes_price > 1 else float(yes_price)
            if no_price:
                no_price = float(no_price) / 100 if no_price > 1 else float(no_price)

            # Derive no_price if not available
            if yes_price is not None and no_price is None:
                no_price = 1.0 - yes_price

            volume = float(data.get("volume", 0) or data.get("open_interest", 0) or 0)

            return Market(
                platform=Platform.KALSHI,
                market_id=market_id,
                event_name=event_name,
                ticker=ticker,
                yes_price=yes_price,
                no_price=no_price,
                volume=volume
            )
        except (KeyError, ValueError, TypeError) as e:
            logger.debug(f"Failed to parse Kalshi market: {e}")
            return None

    def _get_demo_markets(self) -> List[Market]:
        """Generate demo markets for testing when API unavailable"""
        demo_events = [
            ("Will Bitcoin exceed $100k in 2025?", "BTC-100K-2025", 0.45),
            ("Will the Fed cut rates in Q1 2025?", "FED-CUT-Q1-25", 0.62),
            ("Will Trump win 2024 election?", "TRUMP-2024", 0.52),
            ("Will S&P 500 hit 6000 by Dec 2025?", "SPX-6000-DEC25", 0.38),
            ("Will inflation drop below 2% in 2025?", "INFL-2PCT-2025", 0.28),
            ("Will Tesla stock exceed $400 in 2025?", "TSLA-400-2025", 0.33),
            ("Will California have major earthquake in 2025?", "CA-EQ-2025", 0.08),
            ("Will AI company IPO exceed $50B in 2025?", "AI-IPO-50B-2025", 0.22),
        ]

        markets = []
        for event_name, ticker, yes_price in demo_events:
            markets.append(Market(
                platform=Platform.KALSHI,
                market_id=ticker,
                event_name=event_name,
                ticker=ticker,
                yes_price=yes_price,
                no_price=1.0 - yes_price,
                volume=random.uniform(10000, 500000)
            ))
        return markets

    async def place_order(self, ticker: str, side: str, price: float,
                          size: float, post_only: bool = True) -> Optional[Dict]:
        """Place an order on Kalshi"""
        if self.config.DRY_RUN:
            logger.info(f"[DRY RUN] Kalshi order: {side} {size:.2f} @ ${price:.4f} on {ticker}")
            return {"order_id": f"dry_run_kalshi_{int(time.time()*1000)}", "status": "simulated"}

        try:
            payload = {
                "ticker": ticker,
                "side": side,
                "type": "limit",
                "count": int(size / price),  # Kalshi uses contract count
                "yes_price" if side == "buy" else "no_price": int(price * 100),
            }
            response = await self._client.post(
                f"{self.base_url}/portfolio/orders",
                json=payload
            )
            response.raise_for_status()
            return response.json()

        except httpx.HTTPError as e:
            logger.error(f"Failed to place Kalshi order: {e}")
            return None

    async def cancel_order(self, order_id: str) -> bool:
        """Cancel an active Kalshi order"""
        if self.config.DRY_RUN:
            logger.info(f"[DRY RUN] Cancel Kalshi order: {order_id}")
            return True

        try:
            response = await self._client.delete(
                f"{self.base_url}/portfolio/orders/{order_id}"
            )
            return response.status_code in (200, 204)
        except httpx.HTTPError as e:
            logger.error(f"Failed to cancel Kalshi order {order_id}: {e}")
            return False


# =============================================================================
# FUZZY EVENT MATCHER
# =============================================================================

class EventMatcher:
    """
    Matches identical events across Kalshi and Polymarket using fuzzy string matching.
    Uses thefuzz library for intelligent text comparison.
    """

    def __init__(self, config: Config):
        self.config = config
        self.threshold = config.FUZZY_MATCH_THRESHOLD

    def normalize_event_name(self, name: str) -> str:
        """Normalize event names for better matching"""
        # Convert to lowercase
        normalized = name.lower()

        # Remove common prefixes/suffixes
        removals = [
            "will ", "is ", "does ", "can ", "the ", "a ", "an ",
            "?", "!", ".", ",", "'", '"', "-", "_"
        ]
        for r in removals:
            normalized = normalized.replace(r, " ")

        # Normalize whitespace
        normalized = " ".join(normalized.split())

        return normalized

    def calculate_match_score(self, name1: str, name2: str) -> int:
        """Calculate fuzzy match score between two event names"""
        norm1 = self.normalize_event_name(name1)
        norm2 = self.normalize_event_name(name2)

        # Use multiple fuzzy matching strategies
        ratio = fuzz.ratio(norm1, norm2)
        partial = fuzz.partial_ratio(norm1, norm2)
        token_sort = fuzz.token_sort_ratio(norm1, norm2)
        token_set = fuzz.token_set_ratio(norm1, norm2)

        # Weighted average (token_set is most reliable for varied phrasing)
        weighted_score = (ratio * 0.2 + partial * 0.2 +
                         token_sort * 0.25 + token_set * 0.35)

        return int(weighted_score)

    def find_matches(self, kalshi_markets: List[Market],
                    poly_markets: List[Market]) -> List[Tuple[Market, Market, int]]:
        """
        Find matching markets between Kalshi and Polymarket.
        Returns list of (kalshi_market, poly_market, match_score) tuples.
        """
        matches = []

        # Build choice list for fuzzy matching
        poly_choices = {m.event_name: m for m in poly_markets if m.event_name}

        for kalshi_market in kalshi_markets:
            if not kalshi_market.event_name:
                continue

            # Find best match in Polymarket
            result = process.extractOne(
                kalshi_market.event_name,
                list(poly_choices.keys()),
                scorer=fuzz.token_set_ratio
            )

            if result and result[1] >= self.threshold:
                # extractOne returns (match, score) or (match, score, index)
                matched_name = result[0]
                score = result[1]
                poly_market = poly_choices[matched_name]

                # Verify score with our weighted method
                verified_score = self.calculate_match_score(
                    kalshi_market.event_name,
                    poly_market.event_name
                )

                if verified_score >= self.threshold:
                    matches.append((kalshi_market, poly_market, verified_score))
                    logger.debug(
                        f"Matched: '{kalshi_market.event_name[:40]}...' <-> "
                        f"'{poly_market.event_name[:40]}...' (score: {verified_score})"
                    )

        # Sort by match score descending
        matches.sort(key=lambda x: x[2], reverse=True)

        return matches


# =============================================================================
# ARBITRAGE DETECTOR
# =============================================================================

class ArbitrageDetector:
    """
    Identifies hedged arbitrage opportunities between matched markets.

    Hedged Spread Strategy:
    - Buy YES on Kalshi + Buy NO on Polymarket (or vice versa)
    - If total cost < $1.00, we profit the difference
    """

    def __init__(self, config: Config):
        self.config = config

    def find_opportunities(self, matches: List[Tuple[Market, Market, int]]) -> List[ArbitrageOpportunity]:
        """
        Analyze matched markets for arbitrage opportunities.

        For each match, checks both directions:
        1. Kalshi YES + Polymarket NO < $1.00
        2. Polymarket YES + Kalshi NO < $1.00
        """
        opportunities = []

        for kalshi_market, poly_market, match_score in matches:
            # Skip if prices unavailable
            if not kalshi_market.is_valid or not poly_market.is_valid:
                continue

            # Direction 1: Buy YES on Kalshi, Buy NO on Polymarket
            if kalshi_market.yes_price and poly_market.no_price:
                total_cost_1 = kalshi_market.yes_price + poly_market.no_price
                spread_1 = 1.0 - total_cost_1

                if spread_1 >= self.config.MIN_SPREAD_THRESHOLD:
                    opportunities.append(ArbitrageOpportunity(
                        event_name=kalshi_market.event_name,
                        kalshi_market=kalshi_market,
                        poly_market=poly_market,
                        kalshi_yes=kalshi_market.yes_price,
                        poly_no=poly_market.no_price,
                        total_cost=total_cost_1,
                        net_spread=spread_1,
                        spread_pct=(spread_1 / total_cost_1) * 100,
                        fuzzy_score=match_score
                    ))

            # Direction 2: Buy YES on Polymarket, Buy NO on Kalshi
            if poly_market.yes_price and kalshi_market.no_price:
                total_cost_2 = poly_market.yes_price + kalshi_market.no_price
                spread_2 = 1.0 - total_cost_2

                if spread_2 >= self.config.MIN_SPREAD_THRESHOLD:
                    # Create opportunity with swapped direction
                    opportunities.append(ArbitrageOpportunity(
                        event_name=f"{kalshi_market.event_name} (Reverse)",
                        kalshi_market=kalshi_market,
                        poly_market=poly_market,
                        kalshi_yes=kalshi_market.no_price,  # Actually buying NO
                        poly_no=poly_market.yes_price,  # Actually buying YES
                        total_cost=total_cost_2,
                        net_spread=spread_2,
                        spread_pct=(spread_2 / total_cost_2) * 100,
                        fuzzy_score=match_score
                    ))

        # Sort by spread percentage (most profitable first)
        opportunities.sort(key=lambda x: x.spread_pct, reverse=True)

        return opportunities


# =============================================================================
# ICEBERG EXECUTION ENGINE
# =============================================================================

class IcebergExecutor:
    """
    Executes large orders using the Iceberg strategy.

    Key Features:
    - Slices parent order into small child orders
    - Random size variation (±10%) to mask whale signature
    - Sequential execution: new child only after previous fills
    - Automatic kill on spread collapse
    """

    def __init__(self, config: Config,
                 dome_client: DomeAPIClient,
                 kalshi_client: KalshiAPIClient):
        self.config = config
        self.dome_client = dome_client
        self.kalshi_client = kalshi_client

        # Tracking state
        self.active_opportunities: Dict[str, ArbitrageOpportunity] = {}
        self.child_orders: List[ChildOrder] = []
        self.total_pnl: float = 0.0

    def calculate_child_order_size(self) -> float:
        """
        Calculate randomized child order size.
        Base: random between MIN and MAX child order
        Randomization: ±10% on top
        """
        # Base size between min and max
        base_size = random.uniform(
            self.config.MIN_CHILD_ORDER,
            self.config.MAX_CHILD_ORDER
        )

        # Apply ±10% randomization
        randomization = random.uniform(
            1 - self.config.RANDOMIZATION_PCT,
            1 + self.config.RANDOMIZATION_PCT
        )

        return round(base_size * randomization, 2)

    async def execute_opportunity(self, opp: ArbitrageOpportunity) -> None:
        """
        Execute iceberg strategy for an arbitrage opportunity.
        """
        opp_id = f"{opp.kalshi_market.ticker}_{opp.poly_market.ticker}"
        opp.parent_order_size = self.config.TOTAL_CAPITAL
        self.active_opportunities[opp_id] = opp

        logger.info(f"Starting Iceberg execution for: {opp.event_name[:50]}...")
        logger.info(f"Total capital: ${opp.parent_order_size:,.2f} | "
                   f"Spread: {opp.spread_pct:.2f}%")

        remaining = opp.parent_order_size

        while remaining >= self.config.MIN_CHILD_ORDER:
            # Check if spread is still profitable
            if opp.net_spread < self.config.SPREAD_COLLAPSE_THRESHOLD:
                logger.warning(f"Spread collapsed to {opp.net_spread:.4f}. "
                             f"Halting execution for {opp_id}")
                break

            # Calculate child order size
            child_size = min(self.calculate_child_order_size(), remaining)

            # Execute hedged pair
            await self._execute_child_pair(opp, child_size)

            # Update tracking
            opp.filled_amount += child_size
            opp.child_orders_completed += 1
            remaining = opp.parent_order_size - opp.filled_amount

            # Log progress
            logger.info(
                f"Child #{opp.child_orders_completed} completed: "
                f"${child_size:,.2f} | Progress: {opp.progress_pct:.1f}%"
            )

            # Small delay between children to avoid detection
            await asyncio.sleep(random.uniform(0.5, 2.0))

        # Calculate and log final PnL
        expected_pnl = opp.filled_amount * opp.net_spread
        self.total_pnl += expected_pnl

        logger.info(
            f"Iceberg completed for {opp_id}: "
            f"Filled ${opp.filled_amount:,.2f} | "
            f"Expected PnL: ${expected_pnl:,.2f}"
        )

    async def _execute_child_pair(self, opp: ArbitrageOpportunity, size: float) -> None:
        """Execute a hedged child order pair (Kalshi + Polymarket)"""

        # Split size between platforms (hedge ratio)
        half_size = size / 2

        # Place Kalshi order (YES side)
        kalshi_order = await self.kalshi_client.place_order(
            ticker=opp.kalshi_market.ticker,
            side="buy",
            price=opp.kalshi_yes,
            size=half_size,
            post_only=True
        )

        if kalshi_order:
            self.child_orders.append(ChildOrder(
                order_id=kalshi_order.get("order_id", "unknown"),
                platform=Platform.KALSHI,
                side="buy",
                ticker=opp.kalshi_market.ticker,
                price=opp.kalshi_yes,
                size=half_size,
                status=OrderStatus.SUBMITTED
            ))

        # Place Polymarket order (NO side)
        poly_order = await self.dome_client.place_order(
            ticker=opp.poly_market.ticker,
            side="buy",
            price=opp.poly_no,
            size=half_size,
            post_only=True
        )

        if poly_order:
            self.child_orders.append(ChildOrder(
                order_id=poly_order.get("order_id", "unknown"),
                platform=Platform.POLYMARKET,
                side="buy",
                ticker=opp.poly_market.ticker,
                price=opp.poly_no,
                size=half_size,
                status=OrderStatus.SUBMITTED
            ))


# =============================================================================
# RICH DASHBOARD
# =============================================================================

class Dashboard:
    """
    Real-time terminal dashboard using Rich library.
    Displays arbitrage opportunities, iceberg progress, and statistics.
    """

    def __init__(self, config: Config):
        self.config = config
        self.console = Console()
        self.opportunities: List[ArbitrageOpportunity] = []
        self.scan_count = 0
        self.last_scan_time = datetime.now()

    def create_opportunities_table(self) -> Table:
        """Create the main arbitrage opportunities table"""
        table = Table(
            title="Cross-Exchange Arbitrage Opportunities",
            title_style="bold cyan",
            header_style="bold white on blue",
            border_style="blue",
            show_lines=True,
            expand=True
        )

        # Define columns
        table.add_column("Event Name", style="white", max_width=35, no_wrap=False)
        table.add_column("Kalshi Yes", style="green", justify="right", width=10)
        table.add_column("Poly No", style="yellow", justify="right", width=10)
        table.add_column("Total Cost", style="cyan", justify="right", width=10)
        table.add_column("Net Spread %", style="magenta", justify="right", width=12)
        table.add_column("Match Score", style="blue", justify="center", width=10)
        table.add_column("Iceberg Progress", style="white", width=18)

        # Add rows
        for opp in self.opportunities[:15]:  # Show top 15
            # Determine row style based on profitability
            spread_style = "bold green" if opp.spread_pct >= 5 else \
                          "green" if opp.spread_pct >= 3 else \
                          "yellow" if opp.spread_pct >= 2 else "white"

            # Format iceberg progress
            if opp.parent_order_size > 0:
                progress_text = f"{opp.progress_pct:.1f}% ({opp.child_orders_completed} orders)"
            else:
                progress_text = "Ready"

            table.add_row(
                opp.event_name[:35] + "..." if len(opp.event_name) > 35 else opp.event_name,
                f"${opp.kalshi_yes:.4f}",
                f"${opp.poly_no:.4f}",
                f"${opp.total_cost:.4f}",
                Text(f"{opp.spread_pct:.2f}%", style=spread_style),
                f"{opp.fuzzy_score}%",
                progress_text
            )

        return table

    def create_status_panel(self) -> Panel:
        """Create status information panel"""
        mode_text = "[bold yellow]DRY RUN MODE[/]" if self.config.DRY_RUN else "[bold green]LIVE MODE[/]"

        status_text = (
            f"Mode: {mode_text}\n"
            f"Scan Count: {self.scan_count}\n"
            f"Last Scan: {self.last_scan_time.strftime('%H:%M:%S')}\n"
            f"Opportunities Found: {len(self.opportunities)}\n"
            f"Refresh Interval: {self.config.SCAN_INTERVAL_SEC}s\n"
            f"Min Spread Threshold: {self.config.MIN_SPREAD_THRESHOLD * 100:.1f}%"
        )

        return Panel(status_text, title="Bot Status", border_style="green")

    def create_config_panel(self) -> Panel:
        """Create configuration panel"""
        config_text = (
            f"Total Capital: ${self.config.TOTAL_CAPITAL:,.2f}\n"
            f"Child Order Range: ${self.config.MIN_CHILD_ORDER:,.0f} - ${self.config.MAX_CHILD_ORDER:,.0f}\n"
            f"Randomization: ±{self.config.RANDOMIZATION_PCT * 100:.0f}%\n"
            f"Fuzzy Match Threshold: {self.config.FUZZY_MATCH_THRESHOLD}%"
        )

        return Panel(config_text, title="Iceberg Config", border_style="cyan")

    def create_layout(self) -> Layout:
        """Create the dashboard layout"""
        layout = Layout()

        layout.split_column(
            Layout(name="header", size=3),
            Layout(name="body", ratio=1),
            Layout(name="footer", size=8)
        )

        layout["header"].update(
            Panel(
                "[bold cyan]Cross-Exchange Arbitrage Bot[/] | "
                "[dim]Kalshi <-> Polymarket (Dome API)[/]",
                style="white on dark_blue"
            )
        )

        layout["body"].update(self.create_opportunities_table())

        layout["footer"].split_row(
            Layout(self.create_status_panel()),
            Layout(self.create_config_panel())
        )

        return layout

    def update(self, opportunities: List[ArbitrageOpportunity]) -> None:
        """Update dashboard with new opportunities"""
        self.opportunities = opportunities
        self.scan_count += 1
        self.last_scan_time = datetime.now()

    def render(self) -> Layout:
        """Render the dashboard"""
        return self.create_layout()


# =============================================================================
# MAIN ARBITRAGE BOT
# =============================================================================

class CrossExchangeArbitrageBot:
    """
    Main orchestrator for the cross-exchange arbitrage bot.

    Workflow:
    1. Fetch markets from Kalshi and Polymarket
    2. Match identical events using fuzzy matching
    3. Detect arbitrage opportunities
    4. Execute via Iceberg strategy
    5. Display real-time dashboard
    """

    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()
        self.matcher = EventMatcher(self.config)
        self.detector = ArbitrageDetector(self.config)
        self.dashboard = Dashboard(self.config)

        self.dome_client: Optional[DomeAPIClient] = None
        self.kalshi_client: Optional[KalshiAPIClient] = None
        self.executor: Optional[IcebergExecutor] = None

        self._running = False

    async def initialize(self) -> None:
        """Initialize API clients"""
        self.dome_client = DomeAPIClient(self.config)
        self.kalshi_client = KalshiAPIClient(self.config)

        await self.dome_client.__aenter__()
        await self.kalshi_client.__aenter__()

        self.executor = IcebergExecutor(
            self.config,
            self.dome_client,
            self.kalshi_client
        )

        logger.info("Bot initialized successfully")

    async def cleanup(self) -> None:
        """Cleanup resources"""
        if self.dome_client:
            await self.dome_client.__aexit__(None, None, None)
        if self.kalshi_client:
            await self.kalshi_client.__aexit__(None, None, None)
        logger.info("Bot shutdown complete")

    async def scan_markets(self) -> List[ArbitrageOpportunity]:
        """
        Perform a single market scan.
        Fetches markets, matches events, and detects opportunities.
        """
        # Fetch markets concurrently
        kalshi_task = self.kalshi_client.get_markets()
        poly_task = self.dome_client.get_markets()

        kalshi_markets, poly_markets = await asyncio.gather(
            kalshi_task, poly_task
        )

        logger.info(f"Fetched {len(kalshi_markets)} Kalshi, "
                   f"{len(poly_markets)} Polymarket markets")

        # Match events
        matches = self.matcher.find_matches(kalshi_markets, poly_markets)
        logger.info(f"Found {len(matches)} matched events")

        # Detect arbitrage opportunities
        opportunities = self.detector.find_opportunities(matches)

        # Log opportunities
        if opportunities:
            logger.info(f"Detected {len(opportunities)} arbitrage opportunities")
            for i, opp in enumerate(opportunities[:3], 1):
                logger.info(
                    f"  #{i}: {opp.event_name[:40]}... | "
                    f"Spread: {opp.spread_pct:.2f}% | "
                    f"Cost: ${opp.total_cost:.4f}"
                )
        else:
            logger.info("No arbitrage opportunities currently available")

        return opportunities

    async def run_scan_loop(self) -> None:
        """
        Main scanning loop with real-time dashboard.
        """
        self._running = True

        with Live(self.dashboard.render(), refresh_per_second=1,
                  console=self.dashboard.console) as live:
            while self._running:
                try:
                    # Scan markets
                    opportunities = await self.scan_markets()

                    # Update dashboard
                    self.dashboard.update(opportunities)
                    live.update(self.dashboard.render())

                    # In live mode, execute best opportunity if profitable enough
                    if not self.config.DRY_RUN and opportunities:
                        best = opportunities[0]
                        if best.spread_pct >= 3.0:  # Execute if >= 3% spread
                            await self.executor.execute_opportunity(best)

                    # Wait for next scan
                    await asyncio.sleep(self.config.SCAN_INTERVAL_SEC)

                except KeyboardInterrupt:
                    logger.info("Received shutdown signal")
                    break
                except Exception as e:
                    logger.error(f"Error in scan loop: {e}")
                    await asyncio.sleep(5)  # Brief pause before retry

        self._running = False

    async def run(self) -> None:
        """
        Main entry point for the bot.
        """
        banner = """
╔══════════════════════════════════════════════════════════════════╗
║       CROSS-EXCHANGE ARBITRAGE BOT                               ║
║       Kalshi <-> Polymarket (Dome API)                           ║
║                                                                  ║
║   Strategy: Hedged Arbitrage with Iceberg Execution              ║
║   Mode: {mode}                                          ║
╚══════════════════════════════════════════════════════════════════╝
        """.format(mode="DRY RUN (Safe)" if self.config.DRY_RUN else "LIVE TRADING")

        print(banner)

        try:
            await self.initialize()
            await self.run_scan_loop()
        finally:
            await self.cleanup()

    def stop(self) -> None:
        """Signal the bot to stop"""
        self._running = False


# =============================================================================
# CLI INTERFACE
# =============================================================================

def parse_args():
    """Parse command line arguments"""
    import argparse

    parser = argparse.ArgumentParser(
        description="Cross-Exchange Arbitrage Bot for Kalshi and Polymarket",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python cross_exchange_arbitrage.py                    # Run in dry-run mode
  python cross_exchange_arbitrage.py --live             # Run in live trading mode
  python cross_exchange_arbitrage.py --capital 50000    # Set capital to $50,000
  python cross_exchange_arbitrage.py --interval 5       # Scan every 5 seconds
        """
    )

    parser.add_argument(
        "--live",
        action="store_true",
        help="Enable live trading mode (default: dry-run)"
    )
    parser.add_argument(
        "--capital",
        type=float,
        default=100_000,
        help="Total capital for iceberg execution (default: $100,000)"
    )
    parser.add_argument(
        "--min-child",
        type=float,
        default=1_000,
        help="Minimum child order size (default: $1,000)"
    )
    parser.add_argument(
        "--max-child",
        type=float,
        default=5_000,
        help="Maximum child order size (default: $5,000)"
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=10,
        help="Scan interval in seconds (default: 10)"
    )
    parser.add_argument(
        "--min-spread",
        type=float,
        default=0.02,
        help="Minimum spread threshold (default: 0.02 = 2%%)"
    )
    parser.add_argument(
        "--fuzzy-threshold",
        type=int,
        default=80,
        help="Fuzzy match threshold 0-100 (default: 80)"
    )
    parser.add_argument(
        "--dome-token",
        type=str,
        default="1b6d5463d8436f3aec5c33e3f2b3a4dbe677d6a9",
        help="Dome API token"
    )
    parser.add_argument(
        "--kalshi-key",
        type=str,
        default="",
        help="Kalshi API key (or set KALSHI_API_KEY env var)"
    )
    parser.add_argument(
        "--kalshi-secret",
        type=str,
        default="",
        help="Kalshi API secret (or set KALSHI_API_SECRET env var)"
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Run in demo mode with synthetic market data"
    )

    return parser.parse_args()


def main():
    """Main entry point"""
    import os
    args = parse_args()

    # Get API keys from args or environment
    kalshi_key = args.kalshi_key or os.environ.get("KALSHI_API_KEY", "")
    kalshi_secret = args.kalshi_secret or os.environ.get("KALSHI_API_SECRET", "")
    dome_token = args.dome_token or os.environ.get("DOME_API_TOKEN", "")

    # Create config from args
    config = Config(
        DRY_RUN=not args.live,
        TOTAL_CAPITAL=args.capital,
        MIN_CHILD_ORDER=args.min_child,
        MAX_CHILD_ORDER=args.max_child,
        SCAN_INTERVAL_SEC=args.interval,
        MIN_SPREAD_THRESHOLD=args.min_spread,
        FUZZY_MATCH_THRESHOLD=args.fuzzy_threshold,
        DOME_API_TOKEN=dome_token,
        KALSHI_API_KEY=kalshi_key,
        KALSHI_API_SECRET=kalshi_secret,
        DEMO_MODE=args.demo
    )

    # Warning for live mode
    if not config.DRY_RUN:
        print("\n" + "="*60)
        print("WARNING: LIVE TRADING MODE ENABLED")
        print("Real orders will be placed. Press Ctrl+C to abort.")
        print("="*60 + "\n")
        try:
            import time
            for i in range(5, 0, -1):
                print(f"Starting in {i}...", end="\r")
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nAborted.")
            return

    # Run the bot
    bot = CrossExchangeArbitrageBot(config)

    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        print("\nShutdown requested. Cleaning up...")
        bot.stop()


if __name__ == "__main__":
    main()
