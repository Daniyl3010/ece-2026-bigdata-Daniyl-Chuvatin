"""Exercise 2 of the Polaris lab: create the silver_reader catalog role (namespace-level grants on silver only),
a principal role and a principal 'reader', and print an env line with its credential (stored outside the repo)."""
import json
import os
import urllib.parse
import urllib.request

URI = os.environ["POLARIS_URI"]
API = f"{URI}/api/management/v1"
CAT = os.environ["POLARIS_CATALOG"]


def call(method, url, body=None, token=None, form=None):
    data = urllib.parse.urlencode(form).encode() if form else (json.dumps(body).encode() if body is not None else None)
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/x-www-form-urlencoded" if form else "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req) as r:
            txt = r.read().decode()
            return r.status, (json.loads(txt) if txt else {})
    except urllib.error.HTTPError as e:
        return e.code, {}


_, tok = call("POST", f"{URI}/api/catalog/v1/oauth/tokens", form={
    "grant_type": "client_credentials", "client_id": "root", "client_secret": os.environ.get("POLARIS_ROOT_SECRET", "s3cr3t"),
    "scope": "PRINCIPAL_ROLE:ALL"})
T = tok["access_token"]
print("catalog role silver_reader:", call("POST", f"{API}/catalogs/{CAT}/catalog-roles", {"catalogRole": {"name": "silver_reader"}}, T)[0])
for priv in ["NAMESPACE_LIST", "NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA"]:
    st, _ = call("PUT", f"{API}/catalogs/{CAT}/catalog-roles/silver_reader/grants",
                 {"grant": {"type": "namespace", "namespace": ["silver"], "privilege": priv}}, T)
    print(f"grant {priv} on namespace silver:", st)
st, _ = call("PUT", f"{API}/catalogs/{CAT}/catalog-roles/silver_reader/grants",
             {"grant": {"type": "catalog", "privilege": "CATALOG_READ_PROPERTIES"}}, T)
print("grant CATALOG_READ_PROPERTIES on catalog:", st)
print("principal role silver_reader_role:", call("POST", f"{API}/principal-roles", {"principalRole": {"name": "silver_reader_role"}}, T)[0])
st, p = call("POST", f"{API}/principals", {"principal": {"name": "reader", "properties": {}}, "credentialRotationRequired": False}, T)
if st == 409:  # already exists: reset its credentials
    st, p = call("POST", f"{API}/principals/reader/reset", {}, T)
print("principal reader:", st)
print("assign principal role:", call("PUT", f"{API}/principals/reader/principal-roles", {"principalRole": {"name": "silver_reader_role"}}, T)[0])
print("assign catalog role:", call("PUT", f"{API}/principal-roles/silver_reader_role/catalog-roles/{CAT}", {"catalogRole": {"name": "silver_reader"}}, T)[0])
st, g = call("GET", f"{API}/catalogs/{CAT}/catalog-roles/silver_reader/grants", None, T)
print("grants of silver_reader:", [(x.get("type"), x.get("namespace"), x.get("privilege")) for x in g.get("grants", [])])
c = p.get("credentials", {})
with open("/home/onyxia/.polaris-credentials.env", "a") as f:
    f.write(f'POLARIS_READER_CREDENTIAL="{c.get("clientId")}:{c.get("clientSecret")}"\n')
print("credential of reader appended to /home/onyxia/.polaris-credentials.env (not printed)")
