import sys
import os
import configparser
import pytest
from fastapi.testclient import TestClient

# Add project root to sys.path so we can import main
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from main import app, CONFIG_FILE

# Use a fixture to ensure lifespan events (startup/shutdown) are triggered
@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c

def get_valid_token():
    """Read the token from the config file"""
    config = configparser.ConfigParser()
    config.read(CONFIG_FILE)
    # Get the first token found in [Tokens]
    if 'Tokens' in config and config['Tokens']:
        return list(config['Tokens'].values())[0]
    return "default-token"

def test_root_info(client):
    """Test the root endpoint"""
    response = client.get("/")
    assert response.status_code == 200
    json_resp = response.json()
    assert "service" in json_resp
    assert json_resp["service"] == "Crypto Kline Aggregator"

def test_auth_failure(client):
    """Test accessing protected endpoint without token"""
    response = client.get("/api/v1/agg/kline?exchange=binance")
    # Should be 403 Forbidden
    assert response.status_code == 403

def test_auth_success_and_slash_symbols(client):
    """
    Test accessing protected endpoint WITH token.
    Also verifies that symbols with slashes (BTC/USDT) are handled correctly.
    """
    token = get_valid_token()
    headers = {"X-API-KEY": token}
    
    # We use a limit=1 to minimize load
    # This ensures the 'binance' exchange is initialized (lifespan ran)
    response = client.get(
        "/api/v1/agg/kline",
        params={"exchange": "binance", "symbols": "BTC/USDT", "limit": 1},
        headers=headers
    )
    
    # We expect 200 OK
    assert response.status_code == 200
    
    resp_data = response.json()
    assert "data" in resp_data
    assert "exchange" in resp_data
    assert resp_data["exchange"] == "binance"
    
    # Check data field
    data = resp_data["data"]
    assert isinstance(data, dict)
    
    # Check if we got data (might be empty if worker hasn't finished first fetch)
    print(f"Got data: {resp_data}")

def test_config_reload_logic():
    """
    Verify that we can read the config file structure correctly.
    """
    assert os.path.exists(CONFIG_FILE)
    config = configparser.ConfigParser()
    config.read(CONFIG_FILE)
    assert 'System' in config
    assert 'Tokens' in config
