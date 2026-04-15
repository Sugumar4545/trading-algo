import logging
import os, sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from typing import Dict, Any, Optional, List
import requests
import hashlib, pyotp
from dotenv import load_dotenv
from brokers.base import BrokerBase
from kiteconnect import KiteConnect, KiteTicker
from kiteconnect import exceptions as kite_exceptions
import pandas as pd
from threading import Thread

from logger import logger


load_dotenv()


# --- Zerodha Broker ---
class ZerodhaBroker(BrokerBase):
    def __init__(self, without_totp):
        super().__init__()
        self.without_totp = without_totp
        self.kite, self.auth_response_data = self.authenticate()
        # self.kite.set_access_token(self.auth_response_data["access_token"])
        self.kite_ws = KiteTicker(api_key=os.getenv('BROKER_API_KEY'), access_token=self.auth_response_data["access_token"])
        self.tick_counter = 0
        self.symbols = []
        
    def authenticate(self):
        api_key = os.getenv('BROKER_API_KEY')
        api_secret = os.getenv('BROKER_API_SECRET')
        broker_id = os.getenv('BROKER_ID')
        totp_secret = os.getenv('BROKER_TOTP_KEY')
        password = os.getenv('BROKER_PASSWORD')

        if self.without_totp:
            logger.info("Authenticating with Zerodha (manual token mode)")
            kite = KiteConnect(api_key=os.getenv('BROKER_API_KEY'))
            print(f"Please Login to Zerodha and get the request token from the URL.\n {kite.login_url()} \nThen paste the request token here:")
            request_token = input("Request Token: ")
            try:
                resp = kite.generate_session(request_token, os.environ['BROKER_API_SECRET'])
            except kite_exceptions.TokenException as e:
                logger.error(f"Session generation failed - invalid or expired request token: {e}")
                raise
            except kite_exceptions.NetworkException as e:
                logger.error(f"Network error during session generation: {e}")
                raise
            logger.info("Zerodha authentication successful (manual token mode)")
            return kite, resp
        

        if not all([api_key, api_secret, broker_id, totp_secret]):
            logger.error("Missing one or more required environment variables for Zerodha TOTP authentication")
            raise Exception("Missing one or more required environment variables.")

        session = requests.Session()

        # Step 1: Login 
        logger.info(f"Zerodha TOTP login: starting login for broker_id={broker_id}")
        login_url = "https://kite.zerodha.com/api/login"
        login_payload = {
            "user_id": broker_id,
            "password": password,
        }
        try:
            login_resp = session.post(login_url, data=login_payload)
            login_resp.raise_for_status()
        except requests.exceptions.RequestException as e:
            logger.error(f"Zerodha login request failed: {e}")
            raise Exception(f"Login request failed: {e}")
        login_data = login_resp.json()
        if not login_data.get("data"):
            logger.error(f"Zerodha login failed - invalid credentials or unexpected response: {login_data}")
            raise Exception(f"Login failed: {login_data}")
        request_id = login_data["data"]["request_id"]
        logger.info("Zerodha login step 1 (password) succeeded")

        # Step 2: TwoFA
        twofa_url = "https://kite.zerodha.com/api/twofa"
        twofa_payload = {
            "user_id": broker_id,
            "request_id": request_id,
            "twofa_value": pyotp.TOTP(totp_secret).now(),
            # "twofa_type": "totp",
        }
        try:
            twofa_resp = session.post(twofa_url, data=twofa_payload)
            twofa_resp.raise_for_status()
        except requests.exceptions.RequestException as e:
            logger.error(f"Zerodha 2FA request failed: {e}")
            raise Exception(f"2FA request failed: {e}")
        twofa_data = twofa_resp.json()
        if not twofa_data.get("data"):
            logger.error(f"Zerodha 2FA verification failed - invalid TOTP or expired request: {twofa_data}")
            raise Exception(f"2FA failed: {twofa_data}")
        logger.info("Zerodha login step 2 (TOTP 2FA) succeeded")

        kite = KiteConnect(api_key=os.getenv('BROKER_API_KEY'))
        # Step 3: Get request_token from redirect
        connect_url = f"https://kite.trade/connect/login?api_key={api_key}"
        try:
            connect_resp = session.get(connect_url, allow_redirects=True)
        except requests.exceptions.RequestException as e:
            logger.error(f"Zerodha connect redirect request failed: {e}")
            raise Exception(f"Connect redirect failed: {e}")
        if "request_token=" not in connect_resp.url:
            logger.error(f"Failed to get request_token from redirect URL: {connect_resp.url}")
            raise Exception("Failed to get request_token from redirect URL.")
        request_token = connect_resp.url.split("request_token=")[1].split("&")[0]

        try:
            resp = kite.generate_session(request_token, os.environ['BROKER_API_SECRET'])
        except kite_exceptions.TokenException as e:
            logger.error(f"Zerodha session generation failed - invalid or expired request token: {e}")
            raise
        except kite_exceptions.NetworkException as e:
            logger.error(f"Network error during Zerodha session generation: {e}")
            raise
        
        logger.info("Zerodha TOTP authentication completed successfully")
        return kite, resp
    
    def get_orders(self):
        try:
            orders = self.kite.orders()
            logger.info(f"Fetched {len(orders)} orders from Zerodha")
            return orders
        except kite_exceptions.TokenException as e:
            logger.error(f"Token expired or invalid while fetching orders: {e}")
            raise
        except kite_exceptions.NetworkException as e:
            logger.error(f"Network error while fetching orders: {e}")
            raise
        except kite_exceptions.GeneralException as e:
            logger.error(f"Zerodha API error while fetching orders: {e}")
            raise
    
    def get_quote(self, symbol, exchange=None):
        if exchange and ":" not in symbol:
            symbol = exchange + ":" + symbol
        try:
            quote = self.kite.quote(symbol)
            logger.info(f"Fetched quote for {symbol}")
            return quote
        except kite_exceptions.TokenException as e:
            logger.error(f"Token expired or invalid while fetching quote for {symbol}: {e}")
            raise
        except kite_exceptions.InputException as e:
            logger.error(f"Invalid symbol format while fetching quote for {symbol}: {e}")
            raise
        except kite_exceptions.NetworkException as e:
            logger.error(f"Network error while fetching quote for {symbol}: {e}")
            raise
        except kite_exceptions.GeneralException as e:
            logger.error(f"Zerodha API error while fetching quote for {symbol}: {e}")
            raise
    
    def place_gtt_order(self, symbol, quantity, price, transaction_type, order_type, exchange, product, tag="Unknown"):
        if order_type not in ["LIMIT", "MARKET"]:
            raise ValueError(f"Invalid order type: {order_type}")
        
        if transaction_type not in ["BUY", "SELL"]:
            raise ValueError(f"Invalid transaction type: {transaction_type}")
        
        order_obj = {
            "exchange": exchange,
            "tradingsymbol": symbol,
            "transaction_type": transaction_type,
            "quantity": quantity,
            "order_type": order_type,
            "product": product,
            "price": price,
            "tag": tag
        }
        logger.info(f"Placing GTT order for {symbol}: qty={quantity}, price={price}, type={transaction_type}, tag={tag}")
        try:
            last_price = self.get_quote(symbol, exchange)[exchange + ":" + symbol]['last_price']
            order_id = self.kite.place_gtt(trigger_type=self.kite.GTT_TYPE_SINGLE, tradingsymbol=symbol, exchange=exchange, trigger_values=[price], last_price=last_price, orders=order_obj)
            logger.info(f"GTT order placed successfully: trigger_id={order_id['trigger_id']}")
            return order_id['trigger_id']
        except kite_exceptions.InputException as e:
            logger.error(f"Invalid input while placing GTT order for {symbol}: {e}")
            raise
        except kite_exceptions.OrderException as e:
            logger.error(f"Order rejected while placing GTT order for {symbol}: {e}")
            raise
        except kite_exceptions.TokenException as e:
            logger.error(f"Token expired or invalid while placing GTT order for {symbol}: {e}")
            raise
        except kite_exceptions.NetworkException as e:
            logger.error(f"Network error while placing GTT order for {symbol}: {e}")
            raise
        except kite_exceptions.GeneralException as e:
            logger.error(f"Zerodha API error while placing GTT order for {symbol}: {e}")
            raise
    
    def place_order(self, symbol, quantity, price, transaction_type, order_type, variety, exchange, product, tag="Unknown"):
        if order_type == "LIMIT":
            order_type = self.kite.ORDER_TYPE_LIMIT
        elif order_type == "MARKET":
            order_type = self.kite.ORDER_TYPE_MARKET
        else:
            raise ValueError(f"Invalid order type: {order_type}")
        
        if transaction_type == "BUY":
            transaction_type = self.kite.TRANSACTION_TYPE_BUY
        elif transaction_type == "SELL":
            transaction_type = self.kite.TRANSACTION_TYPE_SELL
        else:
            raise ValueError(f"Invalid transaction type: {transaction_type}")
        
        if variety == "REGULAR":
            variety = self.kite.VARIETY_REGULAR
        else:
            raise ValueError(f"Invalid variety: {variety}")
        
        logger.info(f"Placing order for {symbol} with quantity {quantity} at {price} with order type {order_type} and transaction type {transaction_type}, variety {variety}, exchange {exchange}, product {product}, tag {tag}")
        max_attempts = 5
        for order_attempt in range(1, max_attempts + 1):
            try:
                order_id = self.kite.place_order(
                    variety=variety,
                    exchange=exchange,
                    tradingsymbol=symbol,
                    transaction_type=transaction_type,
                    quantity=quantity,
                    product=product,
                    order_type=order_type,
                    price=price if order_type == 'LIMIT' else None,
                    tag=tag
                )
                logger.info(f"Order placed successfully: order_id={order_id}")
                return order_id
            except kite_exceptions.NetworkException as e:
                logger.warning(f"Network error on order attempt {order_attempt}/{max_attempts} for {symbol}: {e}")
                if order_attempt == max_attempts:
                    logger.error(f"Order placement failed after {max_attempts} attempts due to network errors for {symbol}")
                    return -1
            except kite_exceptions.TokenException as e:
                logger.error(f"Token expired or invalid while placing order for {symbol}: {e}")
                return -1
            except kite_exceptions.OrderException as e:
                logger.error(f"Order rejected by exchange for {symbol}: {e}")
                return -1
            except kite_exceptions.InputException as e:
                logger.error(f"Invalid input parameters for order on {symbol}: {e}")
                return -1
            except kite_exceptions.GeneralException as e:
                logger.error(f"Zerodha API error while placing order for {symbol}: {e}")
                return -1
            except Exception as e:
                logger.error(f"Unexpected error on order attempt {order_attempt}/{max_attempts} for {symbol}: {e}")
                if order_attempt == max_attempts:
                    logger.error(f"Order placement failed after {max_attempts} attempts for {symbol}")
                    return -1
        return -1
    

    def get_positions(self):
        try:
            positions = self.kite.positions()
            logger.info(f"Fetched positions from Zerodha: {len(positions.get('net', []))} net, {len(positions.get('day', []))} day")
            return positions
        except kite_exceptions.TokenException as e:
            logger.error(f"Token expired or invalid while fetching positions: {e}")
            raise
        except kite_exceptions.NetworkException as e:
            logger.error(f"Network error while fetching positions: {e}")
            raise
        except kite_exceptions.GeneralException as e:
            logger.error(f"Zerodha API error while fetching positions: {e}")
            raise

    def symbols_to_subscribe(self, symbols):
        self.symbols = symbols

    ## Websocket Calllbacks
    def on_ticks(self, ws, ticks):  # noqa
        """
        This callback is called when the websocket receives a tick.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        # Callback to receive ticks.
        logger.info("Ticks: {}".format(ticks))
        # self.tick_counter += 1

    def on_connect(self, ws, response):  # noqa
        """
        This callback is called when the websocket is connected.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        # Callback on successful connect.
        # Subscribe to a list of instrument_tokens (RELIANCE and ACC here).
        logger.info("Connected")
        # Set RELIANCE to tick in `full` mode.
        ws.subscribe(self.symbols)
        ws.set_mode(ws.MODE_FULL, self.symbols)


    def on_order_update(self, ws, data):
        """
        This callback is called when the websocket receives an order update.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        logger.info("Order update : {}".format(data))

    def on_close(self, ws, code, reason):
        """
        This callback is called when the websocket is closed.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        logger.warning("Connection closed: {code} - {reason}".format(code=code, reason=reason))


    # Callback when connection closed with error.
    def on_error(self, ws, code, reason):
        """
        This callback is called when the websocket encounters an error.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        logger.error("Connection error: {code} - {reason}".format(code=code, reason=reason))


    # Callback when reconnect is on progress
    def on_reconnect(self, ws, attempts_count):
        """
        This callback is called when the websocket is reconnecting.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        logger.info("Reconnecting: {}".format(attempts_count))


    # Callback when all reconnect failed (exhausted max retries)
    def on_noreconnect(self, ws):
        """
        This callback is called when the websocket fails to reconnect.
        This is the skeleton of the callback.
        The actual implementation has to be handled by the user
        """
        logger.info("Reconnect failed.")
    
    def download_instruments(self):
        try:
            instruments = self.kite.instruments()
            self.instruments_df = pd.DataFrame(instruments)
            logger.info(f"Downloaded {len(instruments)} instruments from Zerodha")
        except kite_exceptions.TokenException as e:
            logger.error(f"Token expired or invalid while downloading instruments: {e}")
            raise
        except kite_exceptions.NetworkException as e:
            logger.error(f"Network error while downloading instruments: {e}")
            raise
        except kite_exceptions.GeneralException as e:
            logger.error(f"Zerodha API error while downloading instruments: {e}")
            raise
    
    def get_instruments(self):
        return self.instruments_df
    
    def connect_websocket(self):
        self.kite_ws.on_ticks = self.on_ticks
        self.kite_ws.on_connect = self.on_connect
        self.kite_ws.on_order_update = self.on_order_update
        self.kite_ws.on_close = self.on_close
        self.kite_ws.on_error = self.on_error
        self.kite_ws.on_reconnect = self.on_reconnect
        self.kite_ws.on_noreconnect = self.on_noreconnect
        self.kite_ws.connect(threaded=True)
        
