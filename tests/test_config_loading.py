import sys
import os
import configparser
import time
import pytest

# Add project root to sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main

CONFIG_FILE = "config.conf"

def test_config_loading():
    """Test that config values are loaded correctly into main.py globals"""
    
    # 1. Modify config file temporarily
    config = configparser.ConfigParser()
    config.read(CONFIG_FILE)
    
    original_timeout = config['Exchange']['request_timeout_ms']
    
    # Set a custom value
    config['Exchange']['request_timeout_ms'] = '50000'
    config['Exchange']['concurrency'] = '20'
    
    with open(CONFIG_FILE, 'w') as f:
        config.write(f)
        
    # Force reload
    # We need to simulate time passing or reset _last_check_time
    main._last_check_time = 0
    main.load_config()
    
    # Check if globals updated
    assert main.REQUEST_TIMEOUT_MS == 50000
    assert main.CONCURRENCY == 20
    
    # Restore original config
    config['Exchange']['request_timeout_ms'] = original_timeout
    config['Exchange']['concurrency'] = '10'
    
    with open(CONFIG_FILE, 'w') as f:
        config.write(f)
        
    # Reload again
    main._last_check_time = 0
    main.load_config()
    
    assert main.REQUEST_TIMEOUT_MS == int(original_timeout)
    assert main.CONCURRENCY == 10

if __name__ == "__main__":
    test_config_loading()
