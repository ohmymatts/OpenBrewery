import requests
import json
import logging
from typing import Optional

def send_slack_alert(webhook_url: str, message: str, channel: Optional[str] = None) -> bool:
    """
    Send alert to Slack channel via webhook.
    """
    try:
        payload = {
            "text": message,
            "username": "Brewery Pipeline Bot",
            "icon_emoji": ":beer:"
        }
        
        if channel:
            payload["channel"] = channel
        
        response = requests.post(
            webhook_url,
            data=json.dumps(payload),
            headers={'Content-Type': 'application/json'}
        )
        
        if response.status_code == 200:
            logging.info("Slack alert sent successfully")
            return True
        else:
            logging.error(f"Failed to send Slack alert: {response.status_code} - {response.text}")
            return False
            
    except Exception as e:
        logging.error(f"Error sending Slack alert: {str(e)}")
        return False