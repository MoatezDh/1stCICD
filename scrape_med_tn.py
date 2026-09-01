import json
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse, urlunparse

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ============================================================
# CONFIGURATION
# ============================================================

BASE_URL = "https://www.med.tn"

DOCTOR_INDEX = f"{BASE_URL}/medecin"
PHARMACY_INDEX = f"{BASE_URL}/pharmacie"

DATA_DIR = Path("med_tn_data")
DATA_DIR.mkdir(exist_ok=True)

DB_FILE = DATA_DIR / "crawler_state.sqlite3"

DOCTORS_JSON = DATA_DIR / "doctors.json"
PHARMACIES_JSON = DATA_DIR / "pharmacies.json"

MONGOOSE_SEED = DATA_DIR / "med_tn_seed.js"

REQUEST_DELAY = 2.0
TIMEOUT = 20

# Maximum number of directory pages discovered.
# Set to None for no artificial limit.
MAX_DIRECTORY_PAGES = None

# Set to None for no artificial profile limit.
MAX_PROFILES = None

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": (
        "text/html,application/xhtml+xml,"
        "application/xml;q=0.9,*/*;q=0.8"
    ),
    "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.7",
    "Accept-Encoding": "gzip, deflate",
    "Connection": "keep-alive",
}


# ============================================================
# HTTP SESSION
# ============================================================

def create_session():
    session = requests.Session()

    retry = Retry(
        total=4,
        connect=4,
        read=4,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )

    adapter = HTTPAdapter(
        max_retries=retry,
        pool_connections=5,
        pool_maxsize=5,
    )

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    session.headers.update(HEADERS)

    return session


SESSION = create_session()


# ============================================================
# SQLITE STATE
# ============================================================

def db_connect():
    connection = sqlite3.connect(DB_FILE)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS urls (
            url TEXT PRIMARY KEY,
            type TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            updated_at TEXT NOT NULL
        )
    """)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS records (
            url TEXT PRIMARY KEY,
            type TEXT NOT NULL,
            data TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
    """)

    connection.commit()

    return connection


DB = db_connect()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def register_url(url, url_type):
    DB.execute("""
        INSERT OR IGNORE INTO urls
        (url, type, status, updated_at)
        VALUES (?, ?, 'pending', ?)
    """, (url, url_type, utc_now()))

    DB.commit()


def mark_url_processing(url):
    DB.execute("""
        UPDATE urls
        SET status = 'processing',
            attempts = attempts + 1,
            updated_at = ?
        WHERE url = ?
    """, (utc_now(), url))

    DB.commit()


def mark_url_done(url):
    DB.execute("""
        UPDATE urls
        SET status = 'done',
            error = NULL,
            updated_at = ?
        WHERE url = ?
    """, (utc_now(), url))

    DB.commit()


def mark_url_failed(url, error):
    DB.execute("""
        UPDATE urls
        SET status = 'failed',
            error = ?,
            updated_at = ?
        WHERE url = ?
    """, (str(error)[:2000], utc_now(), url))

    DB.commit()


def reset_processing_urls():
    """
    If the program was killed while processing URLs,
    convert those URLs back to pending.
    """

    DB.execute("""
        UPDATE urls
        SET status = 'pending',
            updated_at = ?
        WHERE status = 'processing'
    """, (utc_now(),))

    DB.commit()


# ============================================================
# TEXT / URL HELPERS
# ============================================================

def clean_text(value):
    if value is None:
        return None

    value = re.sub(r"\s+", " ", str(value))
    value = value.strip()

    return value if value else None


def normalize_url(url):
    if not url:
        return None

    url = urljoin(BASE_URL, url)

    parsed = urlparse(url)

    if parsed.scheme not in {"http", "https"}:
        return None

    if parsed.netloc.lower() not in {
        "med.tn",
        "www.med.tn",
    }:
        return None

    # Remove fragment.
    parsed = parsed._replace(fragment="")

    return urlunparse(parsed)


def path_of(url):
    return urlparse(url).path.lower()


def is_doctor_profile(url):
    if not url:
        return False

    path = path_of(url)

    return (
        path.startswith("/medecin/")
        and path.endswith(".html")
    )


def is_pharmacy_profile(url):
    if not url:
        return False

    path = path_of(url)

    return (
        path.startswith("/pharmacie/")
        and path.endswith(".html")
    )


def is_med_tn(url):
    if not url:
        return False

    return urlparse(url).netloc.lower() in {
        "med.tn",
        "www.med.tn",
    }


# ============================================================
# HTTP
# ============================================================

def fetch(url):
    print(f"GET {url}")

    try:
        response = SESSION.get(
            url,
            timeout=TIMEOUT,
            allow_redirects=True,
        )

        if response.status_code == 429:
            print("HTTP 429 - rate limited.")
            print("Stopping safely. Resume later.")
            return None

        response.raise_for_status()

        content_type = response.headers.get(
            "Content-Type",
            "",
        ).lower()

        if "html" not in content_type:
            print(
                f"Skipping non-HTML response: "
                f"{content_type}"
            )
            return None

        return response.text

    except requests.RequestException as exc:
        print(f"Request error: {exc}")
        return None


# ============================================================
# SOUP HELPERS
# ============================================================

def make_soup(html):
    return BeautifulSoup(
        html,
        "html.parser",
    )


def text_of(tag):
    if not tag:
        return None

    return clean_text(
        tag.get_text(
            " ",
            strip=True,
        )
    )


def first_text(soup, selectors):
    for selector in selectors:
        tag = soup.select_one(selector)

        value = text_of(tag)

        if value:
            return value

    return None


def all_links(soup):
    for tag in soup.select("a[href]"):
        href = normalize_url(
            tag.get("href")
        )

        if href:
            yield href


# ============================================================
# PHONE EXTRACTION
# ============================================================

def extract_phones(soup):
    phones = []

    # Explicit tel links
    for tag in soup.select('a[href^="tel:"]'):
        value = tag.get("href", "")
        value = value.replace("tel:", "")
        value = clean_text(value)

        if value:
            phones.append(value)

    # Search page text
    page_text = soup.get_text(
        " ",
        strip=True,
    )

    patterns = [
        r"\+216[\s.]?\d{2}[\s.]?\d{3}[\s.]?\d{3}",
        r"00216[\s.]?\d{2}[\s.]?\d{3}[\s.]?\d{3}",
    ]

    for pattern in patterns:
        matches = re.findall(
            pattern,
            page_text,
        )

        phones.extend(matches)

    # Deduplicate
    result = []

    for phone in phones:
        phone = clean_text(phone)

        if phone and phone not in result:
            result.append(phone)

    return result


# ============================================================
# JSON-LD
# ============================================================

def extract_json_ld(soup):
    objects = []

    for script in soup.select(
        'script[type="application/ld+json"]'
    ):
        raw = script.string

        if not raw:
            continue

        try:
            value = json.loads(raw)

            if isinstance(value, list):
                objects.extend(value)

            else:
                objects.append(value)

        except Exception:
            continue

    return objects


def json_ld_value(soup, key):
    objects = extract_json_ld(soup)

    for obj in objects:
        if not isinstance(obj, dict):
            continue

        value = obj.get(key)

        if isinstance(value, str):
            return clean_text(value)

    return None


# ============================================================
# LABEL-BASED EXTRACTION
# ============================================================

def extract_labeled_value(
    soup,
    labels,
):
    """
    Attempts to find values next to visible labels.

    This is a fallback because site markup can change.
    """

    labels_lower = [
        label.lower()
        for label in labels
    ]

    for node in soup.find_all(
        string=True
    ):
        raw = clean_text(node)

        if not raw:
            continue

        raw_lower = raw.lower()

        matched_label = None

        for label in labels_lower:
            if label in raw_lower:
                matched_label = label
                break

        if not matched_label:
            continue

        parent = node.parent

        if not parent:
            continue

        # Try next sibling.
        sibling = parent.find_next_sibling()

        if sibling:
            value = text_of(sibling)

            if value:
                return value

        # Try parent.
        value = text_of(parent)

        if value and len(value) < 300:
            cleaned = re.sub(
                rf"{re.escape(matched_label)}\s*:?\s*",
                "",
                value,
                flags=re.IGNORECASE,
            )

            cleaned = clean_text(cleaned)

            if cleaned and cleaned.lower() != matched_label:
                return cleaned

    return None


# ============================================================
# PROFILE EXTRACTION
# ============================================================

def scrape_doctor(url):
    html = fetch(url)

    if not html:
        return None

    soup = make_soup(html)

    name = (
        first_text(
            soup,
            [
                "h1",
                '[itemprop="name"]',
                ".doctor-name",
                ".profile-name",
            ],
        )
        or json_ld_value(soup, "name")
    )

    specialty = (
        first_text(
            soup,
            [
                '[itemprop="medicalSpecialty"]',
                ".specialty",
                ".speciality",
                ".doctor-speciality",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Spécialité",
                "Specialité",
                "Specialty",
            ],
        )
    )

    address = (
        first_text(
            soup,
            [
                '[itemprop="streetAddress"]',
                '[itemprop="address"]',
                ".address",
                ".adresse",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Adresse",
                "Address",
            ],
        )
    )

    city = (
        first_text(
            soup,
            [
                '[itemprop="addressLocality"]',
                ".city",
                ".ville",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Ville",
                "City",
            ],
        )
    )

    governorate = (
        first_text(
            soup,
            [
                '[itemprop="addressRegion"]',
                ".governorate",
                ".region",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Gouvernorat",
                "Governorate",
                "Région",
            ],
        )
    )

    phones = extract_phones(soup)

    clinic = extract_labeled_value(
        soup,
        [
            "Clinique",
            "Hôpital",
            "Hospital",
            "Clinic",
        ],
    )

    languages = []

    language_value = extract_labeled_value(
        soup,
        [
            "Langues",
            "Languages",
        ],
    )

    if language_value:
        languages = [
            clean_text(x)
            for x in re.split(
                r"[,;/|]",
                language_value,
            )
            if clean_text(x)
        ]

    return {
        "fullName": name,
        "specialty": specialty,
        "subSpecialty": None,
        "city": city,
        "governorate": governorate,
        "professionalAddress": address,
        "phone": phones,
        "clinicOrHospital": clinic,
        "languages": languages,
        "profileUrl": url,

        "source": "med.tn",
        "sourceProfileUrl": url,

        "scrapedAt": utc_now(),

        # IMPORTANT:
        # Scraping a public directory does NOT mean
        # the provider is verified by Sehha.
        "verificationStatus": "unverified",
    }


def scrape_pharmacy(url):
    html = fetch(url)

    if not html:
        return None

    soup = make_soup(html)

    name = (
        first_text(
            soup,
            [
                "h1",
                '[itemprop="name"]',
                ".pharmacy-name",
                ".profile-name",
            ],
        )
        or json_ld_value(soup, "name")
    )

    address = (
        first_text(
            soup,
            [
                '[itemprop="streetAddress"]',
                '[itemprop="address"]',
                ".address",
                ".adresse",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Adresse",
                "Address",
            ],
        )
    )

    city = (
        first_text(
            soup,
            [
                '[itemprop="addressLocality"]',
                ".city",
                ".ville",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Ville",
                "City",
            ],
        )
    )

    governorate = (
        first_text(
            soup,
            [
                '[itemprop="addressRegion"]',
                ".governorate",
                ".region",
            ],
        )
        or extract_labeled_value(
            soup,
            [
                "Gouvernorat",
                "Governorate",
                "Région",
            ],
        )
    )

    phones = extract_phones(soup)

    opening_hours = extract_labeled_value(
        soup,
        [
            "Horaires",
            "Heures",
            "Opening hours",
            "Hours",
        ],
    )

    return {
        "name": name,
        "city": city,
        "governorate": governorate,
        "professionalAddress": address,
        "phone": phones,
        "openingHours": opening_hours,
        "profileUrl": url,

        "source": "med.tn",
        "sourceProfileUrl": url,

        "scrapedAt": utc_now(),

        "verificationStatus": "unverified",
    }


# ============================================================
# DIRECTORY DISCOVERY
# ============================================================

def discover_directory_pages(
    index_url,
    profile_predicate,
    directory_prefix,
):
    """
    Discover directory/category pages and profile links.

    We do NOT assume:
        ?page=1
        ?page=2

    Instead we follow actual links exposed by med.tn.
    """

    pending = [index_url]

    visited = set()

    profiles = set()

    while pending:

        if (
            MAX_DIRECTORY_PAGES is not None
            and len(visited) >= MAX_DIRECTORY_PAGES
        ):
            break

        current = pending.pop(0)

        if current in visited:
            continue

        visited.add(current)

        print(
            f"\nDirectory "
            f"{len(visited)}: {current}"
        )

        html = fetch(current)

        if not html:
            continue

        soup = make_soup(html)

        # --------------------------------------------
        # Profiles
        # --------------------------------------------

        for link in all_links(soup):
            if profile_predicate(link):
                profiles.add(link)

                register_url(
                    link,
                    (
                        "doctor"
                        if profile_predicate == is_doctor_profile
                        else "pharmacy"
                    ),
                )

        print(
            f"Profiles discovered so far: "
            f"{len(profiles)}"
        )

        # --------------------------------------------
        # Directory/category/pagination links
        # --------------------------------------------

        for link in all_links(soup):

            if not is_med_tn(link):
                continue

            path = path_of(link)

            # Don't crawl profile pages here.
            if profile_predicate(link):
                continue

            if not path.startswith(
                directory_prefix
            ):
                continue

            if link not in visited and link not in pending:
                pending.append(link)

        time.sleep(REQUEST_DELAY)

    return profiles


# ============================================================
# SAVE RECORD
# ============================================================

def save_record(
    url,
    record_type,
    data,
):
    DB.execute("""
        INSERT INTO records
        (
            url,
            type,
            data,
            created_at,
            updated_at
        )
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(url)
        DO UPDATE SET
            type = excluded.type,
            data = excluded.data,
            updated_at = excluded.updated_at
    """, (
        url,
        record_type,
        json.dumps(
            data,
            ensure_ascii=False,
        ),
        utc_now(),
        utc_now(),
    ))

    DB.commit()


# ============================================================
# PROCESS PROFILES
# ============================================================

def process_profiles(
    profile_type,
):
    rows = DB.execute("""
        SELECT url
        FROM urls
        WHERE type = ?
        AND status IN ('pending', 'failed')
        ORDER BY rowid
    """, (profile_type,)).fetchall()

    urls = [
        row[0]
        for row in rows
    ]

    if MAX_PROFILES is not None:
        urls = urls[:MAX_PROFILES]

    print(
        f"\n{profile_type.upper()} "
        f"profiles to process: {len(urls)}"
    )

    for index, url in enumerate(
        urls,
        start=1,
    ):
        print(
            f"\n[{index}/{len(urls)}] "
            f"{url}"
        )

        mark_url_processing(url)

        try:
            if profile_type == "doctor":
                record = scrape_doctor(url)
            else:
                record = scrape_pharmacy(url)

            if not record:
                mark_url_failed(
                    url,
                    "No record extracted",
                )

                time.sleep(REQUEST_DELAY)

                continue

            # Save immediately.
            save_record(
                url,
                profile_type,
                record,
            )

            mark_url_done(url)

            print(
                "  Saved:"
                f" {record.get('fullName') or record.get('name')}"
            )

        except KeyboardInterrupt:
            print(
                "\nInterrupted by user."
            )
            print(
                "Progress is already saved."
            )
            raise

        except Exception as exc:
            print(
                f"  Processing error: {exc}"
            )

            mark_url_failed(
                url,
                exc,
            )

        time.sleep(REQUEST_DELAY)


# ============================================================
# EXPORT JSON
# ============================================================

def get_records(record_type):
    rows = DB.execute("""
        SELECT data
        FROM records
        WHERE type = ?
        ORDER BY rowid
    """, (record_type,)).fetchall()

    records = []

    for row in rows:
        try:
            records.append(
                json.loads(row[0])
            )
        except json.JSONDecodeError:
            continue

    return records


def export_json():
    doctors = get_records("doctor")
    pharmacies = get_records("pharmacy")

    with open(
        DOCTORS_JSON,
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(
            doctors,
            file,
            ensure_ascii=False,
            indent=2,
        )

    with open(
        PHARMACIES_JSON,
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(
            pharmacies,
            file,
            ensure_ascii=False,
            indent=2,
        )

    print(
        f"\nJSON exported:"
        f"\n  Doctors: {len(doctors)}"
        f"\n  Pharmacies: {len(pharmacies)}"
    )

    return doctors, pharmacies


# ============================================================
# MONGOOSE SEED EXPORT
# ============================================================

def export_mongoose_seed(
    doctors,
    pharmacies,
):
    """
    Generates a Node/Mongoose seed script.

    IMPORTANT:
    Change the model import paths to match Sehha.
    """

    doctors_json = json.dumps(
        doctors,
        ensure_ascii=False,
        indent=2,
    )

    pharmacies_json = json.dumps(
        pharmacies,
        ensure_ascii=False,
        indent=2,
    )

    js = f"""/**
 * Generated from med.tn public directory data.
 *
 * IMPORTANT:
 * - Change the Mongoose model import paths.
 * - These providers are UNVERIFIED.
 * - Do not automatically activate them as Sehha providers.
 */

require("dotenv").config();

const mongoose = require("mongoose");

// TODO: Change these paths to your real Sehha models.
const Doctor = require("./models/Doctor");
const Laboratory = require("./models/Laboratory");

const doctors = {doctors_json};

const pharmacies = {pharmacies_json};

async function seed() {{
  if (!process.env.MONGO_URI) {{
    throw new Error("MONGO_URI is missing");
  }}

  await mongoose.connect(
    process.env.MONGO_URI
  );

  console.log("Connected to MongoDB");

  let doctorInserted = 0;
  let doctorSkipped = 0;

  for (const doctor of doctors) {{
    try {{
      const exists = await Doctor.findOne({{
        $or: [
          {{
            profileUrl: doctor.profileUrl
          }},
          {{
            sourceProfileUrl:
              doctor.sourceProfileUrl
          }}
        ]
      }});

      if (exists) {{
        doctorSkipped++;
        continue;
      }}

      await Doctor.create({{
        ...doctor,

        // Never import as verified.
        verificationStatus:
          "unverified",

        // If your model has this field:
        source:
          "med.tn"
      }});

      doctorInserted++;
    }} catch (error) {{
      console.error(
        "Doctor insert failed:",
        doctor.profileUrl,
        error.message
      );
    }}
  }}

  let pharmacyInserted = 0;
  let pharmacySkipped = 0;

  for (const pharmacy of pharmacies) {{
    try {{
      const exists =
        await Laboratory.findOne({{
          $or: [
            {{
              profileUrl:
                pharmacy.profileUrl
            }},
            {{
              sourceProfileUrl:
                pharmacy.sourceProfileUrl
            }}
          ]
        }});

      if (exists) {{
        pharmacySkipped++;
        continue;
      }}

      await Laboratory.create({{
        ...pharmacy,

        verificationStatus:
          "unverified",

        source:
          "med.tn"
      }});

      pharmacyInserted++;
    }} catch (error) {{
      console.error(
        "Pharmacy insert failed:",
        pharmacy.profileUrl,
        error.message
      );
    }}
  }}

  console.log("");
  console.log("Seed complete");
  console.log(
    "Doctors inserted:",
    doctorInserted
  );
  console.log(
    "Doctors skipped:",
    doctorSkipped
  );
  console.log(
    "Pharmacies inserted:",
    pharmacyInserted
  );
  console.log(
    "Pharmacies skipped:",
    pharmacySkipped
  );

  await mongoose.disconnect();
}}

seed().catch(async (error) => {{
  console.error(error);

  try {{
    await mongoose.disconnect();
  }} catch (_) {{}}

  process.exit(1);
}});
"""

    with open(
        MONGOOSE_SEED,
        "w",
        encoding="utf-8",
    ) as file:
        file.write(js)

    print(
        f"Mongoose seed generated: "
        f"{MONGOOSE_SEED}"
    )


# ============================================================
# STATUS
# ============================================================

def print_status():
    print("\n" + "=" * 60)
    print("CRAWLER STATUS")
    print("=" * 60)

    for url_type in [
        "doctor",
        "pharmacy",
    ]:
        rows = DB.execute("""
            SELECT status, COUNT(*)
            FROM urls
            WHERE type = ?
            GROUP BY status
        """, (url_type,)).fetchall()

        print(f"\n{url_type.upper()}")

        for status, count in rows:
            print(
                f"  {status}: {count}"
            )

    doctor_records = DB.execute("""
        SELECT COUNT(*)
        FROM records
        WHERE type = 'doctor'
    """).fetchone()[0]

    pharmacy_records = DB.execute("""
        SELECT COUNT(*)
        FROM records
        WHERE type = 'pharmacy'
    """).fetchone()[0]

    print(
        f"\nSaved doctor records: "
        f"{doctor_records}"
    )

    print(
        f"Saved pharmacy records: "
        f"{pharmacy_records}"
    )


# ============================================================
# MAIN
# ============================================================

def main():
    print("=" * 60)
    print("MED.TN -> SEHHA DATA IMPORTER")
    print("=" * 60)

    reset_processing_urls()

    # --------------------------------------------------------
    # DOCTORS
    # --------------------------------------------------------

    print("\nDiscovering doctor directories...")

    doctor_profiles = discover_directory_pages(
        DOCTOR_INDEX,
        is_doctor_profile,
        "/medecin",
    )

    print(
        f"\nDoctor profiles discovered: "
        f"{len(doctor_profiles)}"
    )

    # --------------------------------------------------------
    # PHARMACIES
    # --------------------------------------------------------

    print(
        "\nDiscovering pharmacy directories..."
    )

    pharmacy_profiles = discover_directory_pages(
        PHARMACY_INDEX,
        is_pharmacy_profile,
        "/pharmacie",
    )

    print(
        f"\nPharmacy profiles discovered: "
        f"{len(pharmacy_profiles)}"
    )

    # --------------------------------------------------------
    # SCRAPE DOCTORS
    # --------------------------------------------------------

    process_profiles("doctor")

    # --------------------------------------------------------
    # SCRAPE PHARMACIES
    # --------------------------------------------------------

    process_profiles("pharmacy")

    # --------------------------------------------------------
    # EXPORT
    # --------------------------------------------------------

    doctors, pharmacies = export_json()

    export_mongoose_seed(
        doctors,
        pharmacies,
    )

    print_status()

    print("\nFinished.")


if __name__ == "__main__":
    try:
        main()

    except KeyboardInterrupt:
        print(
            "\n\nStopped by user."
        )
        print(
            "Your progress is saved."
        )
        print(
            "Run the script again to resume."
        )
