"""TEMPLATE - Microsoft Graph usage & performance pull (custom job).

Complements the M365 managed connector (which covers audit + DLP tables)
with the usage and performance surfaces that matter for the POC scope:

  - Teams: call records / direct routing calls (quality, jitter, loss)
  - Intune / device management: managed devices and their health
  - Cloud PC: usage and performance reports

Pattern: a scheduled job authenticates to Graph with OAuth client
credentials, pages through an endpoint, and writes JSON lines into the
landing volume. The same Auto Loader lane that runs today picks the files
up - no new platform machinery, only a new folder and (optionally) a new
pipeline reading it.

The Nexonious asset-tracking pull (REST API, no managed connector) uses
this same shape: authenticate -> page -> write JSON lines -> Auto Loader.

Everything below is kept fully commented out - uncomment, fill in the
secrets scope, and deploy alongside generate_vendor_exports.py as another
job task or a separate job.

Rules (see README.md):
  - credentials only via Databricks secrets / UC connections, never inline
  - land raw JSON first; transform in the pipeline, not in the pull
  - keep the pull idempotent per window (overwrite one file per window)
"""

# import json
# import requests

# TENANT_ID = "<tenant-id>"
# CLIENT_ID = dbutils.secrets.get(scope="moe", key="m365_client_id")
# CLIENT_SECRET = dbutils.secrets.get(scope="moe", key="m365_client_secret")
#
# GRAPH = "https://graph.microsoft.com/v1.0"
# LANDING = "/Volumes/workspace/moe_network_raw/network_exports/graph"
#
# # Usage & performance surfaces in scope. Add/remove to fit.
# ENDPOINTS = {
#     # datetime-windowed endpoints carry {FROM}/{TO} placeholders that
#     # main() fills with the pull window (ISO 8601, e.g. 2026-12-28T00:00:00Z)
#     "teams_direct_routing_calls": (
#         GRAPH + "/communications/callRecords/"
#         "getDirectRoutingCalls(fromDateTime={FROM},toDateTime={TO})"
#     ),
#     "intune_managed_devices": GRAPH + "/deviceManagement/managedDevices",
#     "cloud_pc_reports": GRAPH + "/deviceManagement/virtualEndpoint/reports",
# }
#
#
# def token() -> str:
#     """OAuth client-credentials token for the Graph app registration."""
#     r = requests.post(
#         f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token",
#         data={
#             "client_id": CLIENT_ID,
#             "client_secret": CLIENT_SECRET,
#             "scope": "https://graph.microsoft.com/.default",
#             "grant_type": "client_credentials",
#         },
#         timeout=30,
#     )
#     r.raise_for_status()
#     return r.json()["access_token"]
#
#
# def pull(name: str, first_url: str, headers: dict, out_path: str) -> None:
#     """Page through an endpoint (@odata.nextLink) and append JSON lines.
#
#     One file per (source, window) keeps reruns of the same window
#     idempotent when combined with the Auto Loader checkpoint.
#     """
#     url, n = first_url, 0
#     with open(f"{out_path}.jsonl", "w") as out:
#         while url:
#             resp = requests.get(url, headers=headers, timeout=60)
#             resp.raise_for_status()
#             payload = resp.json()
#             for record in payload.get("value", []):
#                 out.write(json.dumps(record) + "\n")
#                 n += 1
#             url = payload.get("@odata.nextLink")  # None on the last page
#     print(f"{name}: {n} records -> {out_path}.jsonl")
#
#
# def main() -> None:
#     from datetime import datetime, timedelta, timezone
#     to_dt = datetime.now(timezone.utc).replace(second=0, microsecond=0)
#     from_dt = to_dt - timedelta(hours=1)
#     headers = {"Authorization": f"Bearer {token()}",
#                "Accept": "application/json"}
#     for name, endpoint in ENDPOINTS.items():
#         url = endpoint.format(FROM=from_dt.isoformat(),
#                               TO=to_dt.isoformat()) if "{FROM}" in endpoint else endpoint
#         pull(name, url, headers, f"{LANDING}/{name}")
#
#
# if __name__ == "__main__":
#     main()
