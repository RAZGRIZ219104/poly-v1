"""
Polymarket Trader — handles authenticated order placement and balance queries.
Reused from kalpo-v1 with minimal changes.
"""

import logging
import os
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import (
    AssetType,
    BalanceAllowanceParams,
    MarketOrderArgs,
    OrderArgs,
    OrderType,
    PartialCreateOrderOptions,
)
from py_clob_client.order_builder.constants import BUY, SELL

load_dotenv()

log = logging.getLogger("poly.trader")

POLY_CLOB_HOST = "https://clob.polymarket.com"
POLY_CHAIN_ID = 137
POLY_PRIVATE_KEY = os.getenv("POLY_PRIVATE_KEY", "")
POLY_FUNDER = os.getenv("POLY_FUNDER", "")
POLY_SIG_TYPE = int(os.getenv("POLY_SIGNATURE_TYPE", "0"))


@dataclass
class PolyOrderResult:
    success: bool
    order_id: Optional[str] = None
    status: str = ""
    error: str = ""


class PolyTrader:

    def __init__(
        self,
        private_key: str = POLY_PRIVATE_KEY,
        funder: str = POLY_FUNDER,
        sig_type: int = POLY_SIG_TYPE,
        host: str = POLY_CLOB_HOST,
        chain_id: int = POLY_CHAIN_ID,
    ):
        self._private_key = private_key
        self._funder = funder
        self._sig_type = sig_type
        self._host = host
        self._chain_id = chain_id
        self._client: Optional[ClobClient] = None

    def _ensure_client(self):
        if self._client is not None:
            return
        if not self._private_key:
            raise ValueError("POLY_PRIVATE_KEY required")
        funder = self._funder or None
        self._client = ClobClient(
            self._host,
            key=self._private_key,
            chain_id=self._chain_id,
            signature_type=self._sig_type,
            funder=funder,
        )
        self._client.set_api_creds(self._client.create_or_derive_api_creds())
        log.info("Polymarket client initialized (address=%s)", self._client.get_address()[:10] + "…")

    def get_balance(self) -> Optional[float]:
        try:
            self._ensure_client()
            resp = self._client.get_balance_allowance(
                BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
            )
            if isinstance(resp, dict):
                return int(resp.get("balance", "0")) / 1_000_000
            return None
        except Exception as e:
            log.error("get_balance failed: %s", e)
            return None

    def get_conditional_balance(self, token_id: str) -> Optional[float]:
        try:
            self._ensure_client()
            resp = self._client.get_balance_allowance(
                BalanceAllowanceParams(asset_type=AssetType.CONDITIONAL, token_id=token_id)
            )
            if isinstance(resp, dict):
                return int(resp.get("balance", "0")) / 1_000_000
            return None
        except Exception as e:
            log.error("get_conditional_balance failed: %s", e)
            return None

    def buy_market(
        self, token_id: str, size: float,
        tick_size: str = "0.01", neg_risk: bool = False,
    ) -> PolyOrderResult:
        try:
            self._ensure_client()
            order_args = MarketOrderArgs(token_id=token_id, amount=size, side=BUY)
            options = PartialCreateOrderOptions(tick_size=tick_size, neg_risk=neg_risk)
            log.info("MARKET BUY %s x%.2f shares", token_id[:12], size)
            order = self._client.create_market_order(order_args, options)
            resp = self._client.post_order(order, OrderType.FAK)
            order_id = resp.get("orderID", "") if isinstance(resp, dict) else ""
            status = resp.get("status", "") if isinstance(resp, dict) else str(resp)
            log.info("MARKET BUY response: id=%s status=%s", order_id, status)
            return PolyOrderResult(success=True, order_id=order_id, status=status)
        except Exception as e:
            log.error("MARKET BUY failed: %s", e)
            return PolyOrderResult(success=False, error=str(e))

    def sell_market(
        self, token_id: str, size: float,
        tick_size: str = "0.01", neg_risk: bool = False,
    ) -> PolyOrderResult:
        try:
            self._ensure_client()
            order_args = MarketOrderArgs(token_id=token_id, amount=size, side=SELL)
            options = PartialCreateOrderOptions(tick_size=tick_size, neg_risk=neg_risk)
            log.info("MARKET SELL %s x%.2f shares", token_id[:12], size)
            order = self._client.create_market_order(order_args, options)
            resp = self._client.post_order(order, OrderType.FAK)
            order_id = resp.get("orderID", "") if isinstance(resp, dict) else ""
            status = resp.get("status", "") if isinstance(resp, dict) else str(resp)
            log.info("MARKET SELL response: id=%s status=%s", order_id, status)
            return PolyOrderResult(success=True, order_id=order_id, status=status)
        except Exception as e:
            log.error("MARKET SELL failed: %s", e)
            return PolyOrderResult(success=False, error=str(e))

    def buy_limit(
        self, token_id: str, price: float, size: float,
        tick_size: str = "0.01", neg_risk: bool = False,
    ) -> PolyOrderResult:
        try:
            self._ensure_client()
            order_args = OrderArgs(token_id=token_id, price=price, size=size, side=BUY)
            options = PartialCreateOrderOptions(tick_size=tick_size, neg_risk=neg_risk)
            log.info("BUY %s x%.2f @ $%.4f", token_id[:12], size, price)
            resp = self._client.create_and_post_order(order_args, options)
            order_id = resp.get("orderID", "") if isinstance(resp, dict) else ""
            status = resp.get("status", "") if isinstance(resp, dict) else str(resp)
            log.info("BUY response: id=%s status=%s", order_id, status)
            return PolyOrderResult(success=True, order_id=order_id, status=status)
        except Exception as e:
            log.error("BUY failed: %s", e)
            return PolyOrderResult(success=False, error=str(e))

    def sell_limit(
        self, token_id: str, price: float, size: float,
        tick_size: str = "0.01", neg_risk: bool = False,
    ) -> PolyOrderResult:
        try:
            self._ensure_client()
            order_args = OrderArgs(token_id=token_id, price=price, size=size, side=SELL)
            options = PartialCreateOrderOptions(tick_size=tick_size, neg_risk=neg_risk)
            log.info("SELL %s x%.2f @ $%.4f", token_id[:12], size, price)
            resp = self._client.create_and_post_order(order_args, options)
            order_id = resp.get("orderID", "") if isinstance(resp, dict) else ""
            status = resp.get("status", "") if isinstance(resp, dict) else str(resp)
            log.info("SELL response: id=%s status=%s", order_id, status)
            return PolyOrderResult(success=True, order_id=order_id, status=status)
        except Exception as e:
            log.error("SELL failed: %s", e)
            return PolyOrderResult(success=False, error=str(e))

    def cancel_order(self, order_id: str) -> bool:
        try:
            self._ensure_client()
            self._client.cancel(order_id)
            log.info("Cancelled %s", order_id)
            return True
        except Exception as e:
            log.error("Cancel failed: %s", e)
            return False

    def cancel_all(self) -> bool:
        try:
            self._ensure_client()
            self._client.cancel_all()
            log.info("All orders cancelled")
            return True
        except Exception as e:
            log.error("Cancel all failed: %s", e)
            return False

    def get_open_orders(self) -> list:
        try:
            self._ensure_client()
            from py_clob_client.clob_types import OpenOrderParams
            return self._client.get_orders(OpenOrderParams()) or []
        except Exception as e:
            log.error("get_orders failed: %s", e)
            return []

    def get_market_config(self, condition_id: str) -> tuple[str, bool]:
        try:
            self._ensure_client()
            market = self._client.get_market(condition_id)
            tick_size = str(market.get("minimum_tick_size", "0.01") if isinstance(market, dict) else getattr(market, "minimum_tick_size", "0.01"))
            neg_risk = market.get("neg_risk", False) if isinstance(market, dict) else getattr(market, "neg_risk", False)
            return tick_size, neg_risk
        except Exception as e:
            log.warning("get_market_config failed: %s", e)
            return "0.01", False
