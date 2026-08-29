import os
import json
import logging
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, Any, Optional
import requests
from agentic_engine.config import settings

logger = logging.getLogger(__name__)

class NotificationDispatcher:
    """Dispatches real-time incident alerts across Slack, MS Teams, and Email."""

    def __init__(self):
        self.slack_url = settings.SLACK_WEBHOOK_URL
        self.teams_url = settings.TEAMS_WEBHOOK_URL
        self.smtp_host = settings.SMTP_HOST
        self.smtp_port = settings.SMTP_PORT
        self.smtp_user = settings.SMTP_USER
        self.smtp_pass = settings.SMTP_PASSWORD
        self.alert_to = settings.ALERT_EMAIL_TO

    def notify_incident(self, incident: Dict[str, Any], approval_url: str = "http://localhost:8501") -> Dict[str, bool]:
        """Dispatches an incident alert to all configured notification channels."""
        results = {}

        if self.slack_url:
            results["slack"] = self._send_slack(incident, approval_url)
        if self.teams_url:
            results["teams"] = self._send_teams(incident, approval_url)
        if self.smtp_user and self.alert_to:
            results["email"] = self._send_email(incident, approval_url)

        if not results:
            logger.info(f"[Mock Notification] Incident {incident.get('incident_id')} alert recorded for HITL review.")
            results["console"] = True

        return results

    def _send_slack(self, inc: Dict[str, Any], approval_url: str) -> bool:
        payload = {
            "text": f":warning: *ETL Incident Alert: {inc.get('incident_id')}*",
            "blocks": [
                {
                    "type": "header",
                    "text": {"type": "plain_text", "text": f"🚨 ETL Incident: {inc.get('incident_id')}"}
                },
                {
                    "type": "section",
                    "fields": [
                        {"type": "mrkdwn", "text": f"*DAG:* `{inc.get('dag_id')}`"},
                        {"type": "mrkdwn", "text": f"*Task:* `{inc.get('task_id')}`"},
                        {"type": "mrkdwn", "text": f"*Stage:* `{inc.get('stage')}`"},
                        {"type": "mrkdwn", "text": f"*Risk Level:* `{inc.get('risk_level')}`"}
                    ]
                },
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"*Root Cause:* {inc.get('root_cause')}\n*Proposed Fix:* `{inc.get('proposed_action')}`"}
                },
                {
                    "type": "actions",
                    "elements": [
                        {
                            "type": "button",
                            "text": {"type": "plain_text", "text": "Review & Approve Fix"},
                            "url": approval_url,
                            "style": "primary"
                        }
                    ]
                }
            ]
        }
        try:
            res = requests.post(self.slack_url, json=payload, timeout=5)
            return res.status_code == 200
        except Exception as e:
            logger.error(f"Failed to post to Slack: {e}")
            return False

    def _send_teams(self, inc: Dict[str, Any], approval_url: str) -> bool:
        payload = {
            "@type": "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": "d9534f",
            "summary": f"ETL Failure: {inc.get('incident_id')}",
            "sections": [{
                "activityTitle": f"ETL Failure: {inc.get('incident_id')} in {inc.get('dag_id')}.{inc.get('task_id')}",
                "facts": [
                    {"name": "Stage", "value": str(inc.get('stage'))},
                    {"name": "Root Cause", "value": str(inc.get('root_cause'))},
                    {"name": "Proposed Action", "value": str(inc.get('proposed_action'))},
                    {"name": "Risk Level", "value": str(inc.get('risk_level'))}
                ],
                "markdown": True
            }],
            "potentialAction": [{
                "@type": "OpenUri",
                "name": "Approve in Dashboard",
                "targets": [{"os": "default", "uri": approval_url}]
            }]
        }
        try:
            res = requests.post(self.teams_url, json=payload, timeout=5)
            return res.status_code == 200
        except Exception as e:
            logger.error(f"Failed to post to MS Teams: {e}")
            return False

    def _send_email(self, inc: Dict[str, Any], approval_url: str) -> bool:
        try:
            msg = MIMEMultipart("alternative")
            msg["Subject"] = f"[ACTION REQUIRED] ETL Incident {inc.get('incident_id')} - {inc.get('dag_id')}"
            msg["From"] = self.smtp_user
            msg["To"] = self.alert_to

            html = f"""
            <h2>Agentic RAG ETL Incident Alert</h2>
            <p><strong>Incident ID:</strong> {inc.get('incident_id')}</p>
            <p><strong>DAG / Task:</strong> {inc.get('dag_id')} / {inc.get('task_id')}</p>
            <p><strong>Stage:</strong> {inc.get('stage')}</p>
            <p><strong>Root Cause:</strong> {inc.get('root_cause')}</p>
            <p><strong>Proposed Action:</strong> {inc.get('proposed_action')}</p>
            <p><strong>Risk Level:</strong> {inc.get('risk_level')}</p>
            <hr>
            <p><a href="{approval_url}" style="background-color: #007bff; color: white; padding: 10px 20px; text-decoration: none; border-radius: 5px;">Review & Approve Remediation</a></p>
            """
            msg.attach(MIMEText(html, "html"))

            with smtplib.SMTP(self.smtp_host, self.smtp_port) as server:
                server.starttls()
                server.login(self.smtp_user, self.smtp_pass)
                server.sendmail(self.smtp_user, self.alert_to, msg.as_string())
            return True
        except Exception as e:
            logger.error(f"Failed to send email alert: {e}")
            return False
