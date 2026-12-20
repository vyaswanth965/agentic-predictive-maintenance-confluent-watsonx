# update_maximo_workorder.py
import json
import requests
import base64
import logging
import time
from typing import Optional
from urllib.parse import quote

from ibm_watsonx_orchestrate.agent_builder.tools import tool, ToolPermission

logger = logging.getLogger(__name__)

# Disable SSL warnings for self-signed certificates
requests.packages.urllib3.disable_warnings()


def retry_request(func, max_retries=3, initial_delay=2):
    """
    Retry a request function with exponential backoff.
    
    Args:
        func: Function to retry (should return requests.Response)
        max_retries: Maximum number of retry attempts
        initial_delay: Initial delay in seconds (doubles each retry)
    
    Returns:
        requests.Response object
    
    Raises:
        Last exception if all retries fail
    """
    delay = initial_delay
    last_exception = None
    
    for attempt in range(max_retries):
        try:
            logger.info(f"Attempt {attempt + 1}/{max_retries}")
            response = func()
            return response
        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                requests.exceptions.RequestException) as e:
            last_exception = e
            if attempt < max_retries - 1:
                logger.warning(f"Request failed (attempt {attempt + 1}/{max_retries}): {str(e)}")
                logger.info(f"Retrying in {delay} seconds...")
                time.sleep(delay)
                delay *= 2  # Exponential backoff
            else:
                logger.error(f"All {max_retries} attempts failed")
    
    raise last_exception


def member_id_from_keys(siteid: str, wonum: str) -> str:
    """Maximo member id is '_' + base64('SITEID/WONUM')."""
    raw = f"{siteid}/{wonum}".encode("utf-8")
    return "_" + base64.b64encode(raw).decode("ascii")


def lookup_member_url(
    base: str,
    api_key: str,
    siteid: str,
    wonum: str,
    timeout: int = 20
) -> str:
    """Lookup canonical member href."""
    headers = {
        "accept": "application/json",
        "apikey": api_key,
        "Content-Type": "application/json"
    }
    where = quote(f'wonum="{wonum}" and siteid="{siteid}"', safe="")
    url = f"{base}?lean=1&oslc.pageSize=1&oslc.select=wonum,siteid,href,workorderid&oslc.where={where}"
    
    r = requests.get(url, headers=headers, timeout=timeout, verify=False)
    r.raise_for_status()
    body = r.json()
    
    members = (body or {}).get("member") or []
    if not members:
        raise RuntimeError(f"WONUM {wonum} not found in site {siteid}")
    
    href = members[0].get("href") or members[0].get("workorderid") or members[0].get("link")
    if not href:
        raise RuntimeError("Lookup returned no href/workorderid/link")
    
    member_url = href if str(href).startswith("http") else f"{base}/{href}"
    if "?" in member_url:
        if "lean=" not in member_url:
            member_url += "&lean=1"
    else:
        member_url += "?lean=1"
    
    return member_url


@tool(
    name="update_maximo_workorder",
    description="Update a Maximo Work Order using WONUM. SITEID defaults to BEDFORD.",
    permission=ToolPermission.ADMIN,
)
def update_maximo_workorder(
    wonum: str,
    siteid: str = "BEDFORD",
    description: Optional[str] = None,
    longtext: Optional[str] = None,
    priority: Optional[int] = None
) -> str:
    """
    Required:
      - wonum (digits only)

    Optional:
      - siteid (default: BEDFORD)
      - description (updates workorder description)
      - longtext (adds WORK worklog entry with longdescription)
      - priority (work order priority: 1=Critical, 2=High, 3=Medium, 4=Low)

    Returns JSON string.
    """

    # --------------------------------------------------
    # 0) VALIDATE INPUT
    # --------------------------------------------------
    if not wonum or not wonum.isdigit():
        return json.dumps({
            "ok": False,
            "error": "Parameter 'wonum' is required and must be digits only."
        })

    siteid = siteid or "BEDFORD"

    # --------------------------------------------------
    # 1) HARDCODED CREDENTIALS
    # --------------------------------------------------
    mas_host = "https://YOUR_MAXIMO_HOST"
    api_key = "YOUR_MAXIMO_API_KEY"

    base = f"{mas_host.rstrip('/')}/maximo/api/os/mxapiwo"

    # --------------------------------------------------
    # 2) UPDATE DESCRIPTION (via lookup href)
    # --------------------------------------------------
    if description:
        try:
            member_url = lookup_member_url(base, api_key, siteid, wonum, timeout=20)
            
            headers = {
                "accept": "application/json",
                "x-method-override": "PATCH",
                "patchtype": "MERGE",
                "apikey": api_key,
                "Content-Type": "application/json",
                "properties": "workorderid,wonum,description,status,siteid,orgid",
            }
            
            payload = {"description": description}
            
            resp = requests.post(
                member_url,
                headers=headers,
                json=payload,
                timeout=20,
                verify=False
            )
            resp.raise_for_status()

        except Exception as e:
            return json.dumps({
                "ok": False,
                "wonum": wonum,
                "siteid": siteid,
                "error": f"Update failed: {e}"
            })

    # --------------------------------------------------
    # 2.5) UPDATE PRIORITY (via base64 member ID with retry)
    # --------------------------------------------------
    if priority is not None:
        try:
            member_id = member_id_from_keys(siteid, wonum)
            member_url = f"{base}/{member_id}?lean=1"
            
            headers = {
                "accept": "application/json",
                "content-type": "application/json",
                "apikey": api_key,
                "x-method-override": "PATCH",
                "patchtype": "MERGE",
            }
            
            payload = {"wopriority": priority}
            
            logger.info(f"Updating WO {wonum} wopriority to {priority} at {member_url}")
            
            # Use retry logic for network resilience
            def make_priority_request():
                return requests.post(
                    member_url,
                    headers=headers,
                    json=payload,
                    timeout=20,
                    verify=False
                )
            
            resp = retry_request(make_priority_request, max_retries=3, initial_delay=2)
            
            if resp.status_code not in (200, 204):
                raise RuntimeError(
                    f"Priority update failed ({resp.status_code}): {resp.text}"
                )
            
            logger.info(f"Successfully updated WO {wonum} wopriority to {priority}")

        except Exception as e:
            logger.error(f"Priority update failed after retries: {str(e)}")
            return json.dumps({
                "ok": False,
                "wonum": wonum,
                "siteid": siteid,
                "error": f"Priority update failed: {e}"
            })

    # --------------------------------------------------
    # 3) ADD WORKLOG (via base64 member ID)
    # --------------------------------------------------
    if longtext:
        try:
            member_id = member_id_from_keys(siteid, wonum)
            member_url = f"{base}/{member_id}?lean=1"
            
            logger.info(f"Adding worklog to WO {wonum} at {member_url}")
            
            headers = {
                "accept": "application/json",
                "content-type": "application/json",
                "apikey": api_key,
                "x-method-override": "PATCH",
                "patchtype": "MERGE",
            }

            # Build worklog child - match working version exactly
            worklog_child = {
                "description": "Update from Orchestrate",
                "logtype": "WORK",
                "clientviewable": True,
                "description_longdescription": longtext,
                "longdescription": {
                    "ldtext": longtext
                }
            }

            payload = {"worklog": [worklog_child]}
            
            logger.info(f"Worklog payload: {json.dumps(payload, indent=2)[:500]}")

            # Use retry logic for network resilience
            def make_worklog_request():
                return requests.post(
                    member_url,
                    headers=headers,
                    json=payload,
                    timeout=20,
                    verify=False
                )
            
            resp = retry_request(make_worklog_request, max_retries=3, initial_delay=2)

            logger.info(f"Worklog response status: {resp.status_code}")
            logger.info(f"Worklog response body: {resp.text[:500]}")

            if resp.status_code not in (200, 204):
                raise RuntimeError(
                    f"Worklog add failed ({resp.status_code}): {resp.text}"
                )
            
            logger.info(f"Successfully added worklog to WO {wonum}")

        except Exception as e:
            logger.error(f"Worklog creation error: {str(e)}")
            return json.dumps({
                "ok": False,
                "wonum": wonum,
                "siteid": siteid,
                "error": f"Worklog creation failed: {str(e)}"
            })

    # --------------------------------------------------
    # 4) SUCCESS
    # --------------------------------------------------
    return json.dumps({
        "ok": True,
        "wonum": wonum,
        "siteid": siteid
    })

# Made with Bob