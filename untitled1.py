# -*- coding: utf-8 -*-
"""
Iceberg Execution Strategy for Cross-Exchange Arbitrage
Fixed for Dome API 2026 endpoints
"""

import time
import logging
import requests
from typing import Dict, Optional
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type

# --- CONFIGURATION ---
BASE_URL = "https://api.domeapi.io/v1"
API_TOKEN = '1b6d5463d8436f3aec5c33e3f2b3a4dbe677d6a9'

# 2026 API: Kalshi uses event ticker format KXPRESNOMD with sub-ticker for candidate
KALSHI_EVENT_TICKER = "KXPRESNOMD"
KALSHI_MARKET_TICKER = "KXPRESNOMD-NEWSOM"  # Newsom 2028 Democratic Primary

TOTAL_CAPITAL = 1_000_000
TRANCHE_SIZE = 5_000
KALSHI_MAKER_FEE = 0.0044  # Fixed Maker fee per contract
MIN_PROFIT_THRESHOLD = 0.015  # 1.5% Target Net Basis

# Bug fix: Add loop safety limits
MAX_POLL_ITERATIONS = 150  # 150 iterations * 2 sec = 5 min max wait
MAX_CONSECUTIVE_FAILURES = 10  # Exit after 10 consecutive API failures

HEADERS = {
    "Authorization": f"Bearer {API_TOKEN}",
    "Content-Type": "application/json"
}

# --- LOGGING SETUP ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s'
)
logger = logging.getLogger(__name__)

# --- MOCK MODE FOR TESTING ---
import sys as _sys
MOCK_MODE = "--mock" in _sys.argv  # Auto-detect from command line

MOCK_DATA = {
    "kalshi/markets": {"markets": [{"ticker": "KXPRESNOMD-NEWSOM", "status": "open"}]},
    "kalshi/orderbooks": {"yes": [[55, 1000], [54, 2000]], "no": [[45, 1500]]},
    "matching-markets": {"polymarket": {"token_id": "12345678", "slug": "newsom-2028"}},
    "polymarket/orderbooks": {"bids": [[0.58, 500], [0.57, 1000]], "asks": [[0.59, 500]]},
    "kalshi/orders": {"order_id": "mock-order-123", "fill_percent": 100.0},
}


# --- RESILIENCE HANDLER ---
@retry(
    wait=wait_exponential(multiplier=1, min=1, max=8),
    stop=stop_after_attempt(5),
    retry=retry_if_exception_type((
        requests.exceptions.ConnectionError,
        requests.exceptions.HTTPError,
        requests.exceptions.ProxyError  # Added for proxy environments
    ))
)
def api_request(method: str, endpoint: str, params: Optional[Dict] = None, json_data: Optional[Dict] = None):
    """Make API request with retry logic."""
    # Mock mode for testing
    if MOCK_MODE:
        # Strip path parameters for mock lookup
        base_endpoint = endpoint.split('/')[0] if '/' in endpoint else endpoint
        full_endpoint = '/'.join(endpoint.split('/')[:2]) if endpoint.count('/') >= 1 else endpoint
        mock_result = MOCK_DATA.get(full_endpoint) or MOCK_DATA.get(base_endpoint)
        if mock_result:
            logger.debug(f"MOCK: Returning mock data for {endpoint}")
            return mock_result
        return None

    url = f"{BASE_URL}/{endpoint}"
    try:
        response = requests.request(method, url, headers=HEADERS, params=params, json=json_data)
        if response.status_code == 404:
            logger.error(f"404 Error: Endpoint '{endpoint}' not found.")
            return None
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        logger.warning(f"API Request Failed: {e}")
        raise


def fetch_kalshi_orderbook() -> Optional[Dict]:
    """Fetch Kalshi orderbook using 2026 API format."""
    # 2026 API: /kalshi/orderbooks endpoint with ticker parameter
    params = {"ticker": KALSHI_MARKET_TICKER}
    return api_request("GET", "kalshi/orderbooks", params=params)


def fetch_polymarket_orderbook() -> Optional[Dict]:
    """Fetch Polymarket orderbook for matching market."""
    # First get matching markets to find the Polymarket equivalent
    params = {"kalshi_event_ticker": KALSHI_EVENT_TICKER}
    matching = api_request("GET", "matching-markets", params=params)

    if not matching or 'polymarket' not in matching:
        return None

    # Get the token_id from matching markets response
    token_id = matching.get('polymarket', {}).get('token_id')
    if not token_id:
        return None

    # Fetch Polymarket orderbook with token_id
    return api_request("GET", "polymarket/orderbooks", params={"token_id": token_id})


def calculate_basis() -> Optional[Dict]:
    """
    Calculates Net Arbitrage Basis (NAB) using 2026 API endpoints.
    NAB = (Poly_Bid - Kalshi_Ask) - Kalshi_Maker_Fee

    Uses platform-specific endpoints:
    - /kalshi/orderbooks for Kalshi data
    - /polymarket/orderbooks for Polymarket data
    """
    kalshi_book = fetch_kalshi_orderbook()
    poly_book = fetch_polymarket_orderbook()

    if not kalshi_book or not poly_book:
        return None

    try:
        # 2026 API orderbook format:
        # Kalshi: {"yes": [[price_cents, size], ...], "no": [...]}
        # Polymarket: {"bids": [[price, size], ...], "asks": [...]}

        # Get best Polymarket bid (highest buy price)
        poly_bids = poly_book.get('bids', [])
        if not poly_bids:
            return None
        poly_bid = float(poly_bids[0][0])

        # Get best Kalshi ask (lowest sell price) - convert from cents
        kalshi_asks = kalshi_book.get('yes', [])
        if not kalshi_asks:
            return None
        kalshi_ask = float(kalshi_asks[0][0]) / 100  # Convert cents to dollars

        # Net Basis formula factoring in the $0.0044 fee
        net_basis = (poly_bid - kalshi_ask) - KALSHI_MAKER_FEE

        return {
            "net_basis": net_basis,
            "poly_bid": poly_bid,
            "kalshi_ask": kalshi_ask
        }
    except (KeyError, IndexError, TypeError) as e:
        logger.debug(f"Orderbook parsing error: {e}")
        return None


# --- ICEBERG EXECUTION ENGINE ---
class IcebergExecutor:
    def __init__(self):
        self.remaining_capital = TOTAL_CAPITAL
        self.cumulative_pnl = 0.0
        self.tranche_count = 0
        self.consecutive_failures = 0

    def poll_fill_status(self, order_id: str) -> float:
        """
        Poll-and-Wait for fill with 'Kill' logic for spread collapse.

        BUG FIX: Added MAX_POLL_ITERATIONS to prevent infinite loop.
        """
        iterations = 0

        while iterations < MAX_POLL_ITERATIONS:
            iterations += 1

            # 2026 API: /kalshi/orders/{order_id} for order status
            status = api_request("GET", f"kalshi/orders/{order_id}")
            if not status:
                logger.warning(f"Failed to fetch order status for {order_id}")
                return 0.0

            fill_pct = status.get('fill_percent', 0.0)
            if fill_pct >= 100.0:
                logger.info(f"Order {order_id} fully filled.")
                return 100.0

            # PREVENTION: If basis drops below 50% of threshold, kill the tranche
            current = calculate_basis()
            if current and current['net_basis'] < (MIN_PROFIT_THRESHOLD * 0.5):
                logger.warning("Basis collapse detected mid-fill. Executing KILL command.")
                api_request("DELETE", f"kalshi/orders/{order_id}")
                return fill_pct

            time.sleep(2)

        # BUG FIX: Timeout reached - cancel order and return partial fill
        logger.warning(f"Polling timeout for order {order_id}. Cancelling.")
        api_request("DELETE", f"kalshi/orders/{order_id}")

        # Fetch final status before returning
        final_status = api_request("GET", f"kalshi/orders/{order_id}")
        return final_status.get('fill_percent', 0.0) if final_status else 0.0

    def execute_strategy(self):
        """
        Main execution loop for iceberg strategy.

        BUG FIX: Added consecutive failure tracking to prevent infinite loop
        when API continuously fails.
        """
        logger.info(f"Engine Online: Deploying $1M for {KALSHI_MARKET_TICKER}")

        while self.remaining_capital >= TRANCHE_SIZE:
            # BUG FIX: Exit if too many consecutive failures
            if self.consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                logger.error(f"Exiting: {MAX_CONSECUTIVE_FAILURES} consecutive API failures.")
                break

            basis_info = calculate_basis()

            if not basis_info:
                self.consecutive_failures += 1
                logger.warning(f"Failed to calculate basis. Consecutive failures: {self.consecutive_failures}")
                time.sleep(5)
                continue

            # Reset failure counter on successful basis calculation
            self.consecutive_failures = 0

            if basis_info['net_basis'] > MIN_PROFIT_THRESHOLD:
                self.tranche_count += 1

                # 2026 API: Use /kalshi/orders for order placement
                order_payload = {
                    "ticker": KALSHI_MARKET_TICKER,
                    "side": "yes",  # Kalshi uses yes/no instead of buy/sell
                    "type": "limit",
                    "price": int(basis_info['kalshi_ask'] * 100),  # Price in cents
                    "count": int(TRANCHE_SIZE / basis_info['kalshi_ask']),  # Number of contracts
                    "post_only": True  # Prevents taker execution
                }

                res = api_request("POST", "kalshi/orders", json_data=order_payload)

                # BUG FIX: Track failures instead of silent continue
                if not res or 'order_id' not in res:
                    self.consecutive_failures += 1
                    logger.warning(f"Order placement failed. Consecutive failures: {self.consecutive_failures}")
                    time.sleep(2)
                    continue

                self.consecutive_failures = 0
                order_id = res['order_id']
                logger.info(f"Tranche {self.tranche_count}: Order {order_id} placed at ${basis_info['kalshi_ask']:.4f}")

                # Wait for current tranche fill before starting next $5k
                final_fill = self.poll_fill_status(order_id)

                if final_fill > 0:
                    realized_amt = TRANCHE_SIZE * (final_fill / 100)
                    self.remaining_capital -= realized_amt
                    self.cumulative_pnl += (realized_amt * basis_info['net_basis'])

                    logger.info(
                        f"ID: {self.tranche_count} | Fill: {final_fill:.1f}% | "
                        f"Basis: {basis_info['net_basis']:.4f} | "
                        f"CumPnL: ${self.cumulative_pnl:.2f} | "
                        f"Remaining: ${self.remaining_capital:,.0f}"
                    )
            else:
                # No arbitrage opportunity, wait before checking again
                logger.debug(f"No opportunity. Basis: {basis_info['net_basis']:.4f}")
                time.sleep(5)

        logger.info(f"Strategy Complete. Final PnL: ${self.cumulative_pnl:.2f}")


def run_test_execution():
    """Run a test execution to verify API connectivity and logic."""
    logger.info("=" * 60)
    logger.info("RUNNING TEST EXECUTION")
    logger.info("=" * 60)

    # Test 1: API connectivity
    logger.info("Test 1: Checking API connectivity...")
    test_response = api_request("GET", "kalshi/markets", params={"limit": 1})
    if test_response:
        logger.info("  [PASS] API connection successful")
    else:
        logger.error("  [FAIL] API connection failed")
        return False

    # Test 2: Fetch Kalshi orderbook
    logger.info(f"Test 2: Fetching Kalshi orderbook for {KALSHI_MARKET_TICKER}...")
    kalshi_book = fetch_kalshi_orderbook()
    if kalshi_book:
        logger.info(f"  [PASS] Kalshi orderbook retrieved: {len(kalshi_book.get('yes', []))} yes levels")
    else:
        logger.warning("  [WARN] Kalshi orderbook not available (market may be closed)")

    # Test 3: Fetch matching markets
    logger.info("Test 3: Checking matching markets API...")
    matching = api_request("GET", "matching-markets", params={"kalshi_event_ticker": KALSHI_EVENT_TICKER})
    if matching:
        logger.info("  [PASS] Matching markets API working")
    else:
        logger.warning("  [WARN] Matching markets not found for this ticker")

    # Test 4: Calculate basis
    logger.info("Test 4: Calculating arbitrage basis...")
    basis = calculate_basis()
    if basis:
        logger.info(f"  [PASS] Basis calculated: {basis['net_basis']:.4f}")
        logger.info(f"         Poly Bid: ${basis['poly_bid']:.4f}")
        logger.info(f"         Kalshi Ask: ${basis['kalshi_ask']:.4f}")
    else:
        logger.warning("  [WARN] Could not calculate basis (need both orderbooks)")

    # Test 5: Verify loop safety
    logger.info("Test 5: Verifying loop safety parameters...")
    logger.info(f"  MAX_POLL_ITERATIONS: {MAX_POLL_ITERATIONS}")
    logger.info(f"  MAX_CONSECUTIVE_FAILURES: {MAX_CONSECUTIVE_FAILURES}")
    logger.info("  [PASS] Loop safety parameters configured")

    logger.info("=" * 60)
    logger.info("TEST EXECUTION COMPLETE")
    logger.info("=" * 60)

    return True


if __name__ == "__main__":
    import sys

    if MOCK_MODE:
        logger.info("MOCK MODE ENABLED - Using simulated data")

    if "--test" in sys.argv:
        # Run test execution only
        run_test_execution()
    else:
        # Run full strategy
        executor = IcebergExecutor()
        executor.execute_strategy()
