import argparse
import hashlib
import json
import re
import time
import typing
import urllib.parse
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cache
from itertools import repeat
from multiprocessing import Pool
from pathlib import Path
from typing import Any, Optional

import requests
from tqdm import tqdm

POOL_CONCURRENT_PROCESSES = 16
REQUEST_TIMEOUT = 60

CACHE_DIR_PATH = Path(".cache_dir")
CACHE_DIR: Optional[Path] = (
    Path(CACHE_DIR_PATH.read_text(encoding="utf-8").strip())
    if CACHE_DIR_PATH.exists()
    else None
)

VERBOSE_LOGGING = False

session = requests.session()


def send_request_once(query: str, allow_empty: bool):
    cache_file_path = None
    if CACHE_DIR:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)

        cache_name_prefix = re.sub(r"[<>:\"/\\|?*]", "_", query)[:64]
        cache_hash = int.from_bytes(
            hashlib.sha256(query.encode()).digest()[:8], "little"
        )
        cache_file_path = CACHE_DIR / f"{cache_name_prefix}_{cache_hash:x}.json"

        if cache_file_path.exists():
            with cache_file_path.open(encoding="utf-8") as f:
                return json.load(f)

    if VERBOSE_LOGGING:
        print(f"Sending request: {query}")

    url = "https://portalex.technion.ac.il/sap/opu/odata/sap/Z_CM_EV_CDIR_DATA_SRV/$batch?sap-client=700"

    headers = {
        # "Host": "portalex.technion.ac.il",
        # "Connection": "keep-alive",
        # "Content-Length": "955",
        "sec-ch-ua": '"Not/A)Brand";v="8", "Chromium";v="126", "Brave";v="126"',
        "MaxDataServiceVersion": "2.0",
        "Accept-Language": "he",
        "sec-ch-ua-mobile": "?0",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like"
            " Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Content-Type": "multipart/mixed;boundary=batch_1d12-afbf-e3c7",
        "Accept": "multipart/mixed",
        "sap-contextid-accept": "header",
        "sap-cancel-on-close": "true",
        "X-Requested-With": "X",
        "DataServiceVersion": "2.0",
        # "SAP-PASSPORT": SAP_PASSPORT,
        "sec-ch-ua-platform": '"Windows"',
        "Sec-GPC": "1",
        "Origin": "https://portalex.technion.ac.il",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Dest": "empty",
        "Referer": "https://portalex.technion.ac.il/ovv/",
        # "Accept-Encoding": "gzip, deflate, br, zstd",
        # "Cookie": SAP_COOKIE,
    }

    data = f"""
--batch_1d12-afbf-e3c7
Content-Type: application/http
Content-Transfer-Encoding: binary

GET {query} HTTP/1.1
sap-cancel-on-close: true
X-Requested-With: X
sap-contextid-accept: header
Accept: application/json
Accept-Language: he
DataServiceVersion: 2.0
MaxDataServiceVersion: 2.0


--batch_1d12-afbf-e3c7--
"""
    data = data.replace("\n", "\r\n")

    response = session.post(url, headers=headers, data=data, timeout=REQUEST_TIMEOUT)
    if response.status_code != 202:
        raise RuntimeError(f"Bad status code: {response.status_code}, expected 202")

    response_chunks = response.text.replace("\r\n", "\n").strip().split("\n\n")
    if len(response_chunks) != 3:
        raise RuntimeError(f"Invalid response: {response_chunks}")

    json_str = response_chunks[2].split("\n", 1)[0]

    if VERBOSE_LOGGING:
        print(f"Got {len(json_str)} bytes")

    result = json.loads(json_str)

    if not allow_empty and result == {"d": {"results": []}}:
        raise RuntimeError("Empty response")

    if cache_file_path:
        with cache_file_path.open("w", encoding="utf-8") as f:
            json.dump(result, f, indent=2, ensure_ascii=False)

    return result


def send_request(query: str, allow_empty=False):
    delay = 5
    while True:
        try:
            return send_request_once(query, allow_empty)
        except Exception as e:
            print(f"Error: {e} for {query}")
            time.sleep(delay)
            delay = min(delay * 2, 300)


def sap_date_parse(date_str: str):
    match = re.fullmatch(r"/Date\((\d+)\)/", date_str)
    if not match:
        raise RuntimeError(f"Invalid date: {date_str}")

    timestamp = int(match.group(1))
    return datetime.fromtimestamp(timestamp / 1000, timezone.utc)


def to_new_course_number(course):
    match = re.match(r"^9730(\d\d)$", course)
    if match:
        return "970300" + match.group(1)

    match = re.match(r"^(\d\d\d)(\d\d\d)$", course)
    if match:
        return "0" + match.group(1) + "0" + match.group(2)

    return course


def get_last_semesters():
    params = {
        "sap-client": "700",
        "$select": ",".join(
            [
                "PiqYear",
                "PiqSession",
                "Begda",
                "Endda",
            ]
        ),
        # "$inlinecount": "allpages",
    }
    raw_data = send_request(f"SemesterSet?{urllib.parse.urlencode(params)}")
    raw_results = raw_data["d"]["results"]
    if not raw_results:
        raise RuntimeError("No semesters found")

    results = []
    for result in raw_results:
        year = int(result["PiqYear"])
        semester = int(result["PiqSession"])
        if semester not in [200, 201, 202]:
            continue

        begin_date = sap_date_parse(result["Begda"]).strftime("%Y-%m-%d")
        end_date = sap_date_parse(result["Endda"]).strftime("%Y-%m-%d")

        results.append(
            {
                "year": year,
                "semester": semester,
                "start": begin_date,
                "end": end_date,
            },
        )

    def results_sort_key(result):
        return result["year"], result["semester"]

    return sorted(results, key=results_sort_key, reverse=True)


def get_sap_course_numbers(year: int, semester: int):
    params = {
        "sap-client": "700",
        "$skip": "0",
        "$top": "10000",
        "$filter": f"Peryr eq '{year}' and Perid eq '{semester}'",
        "$select": ",".join(
            [
                "Otjid",
            ]
        ),
        # "$inlinecount": "allpages",
    }
    raw_data = send_request(f"SmObjectSet?{urllib.parse.urlencode(params)}")
    return [x["Otjid"] for x in raw_data["d"]["results"]]


def get_sap_course(year: int, semester: int, course: str):
    params = {
        "sap-client": "700",
        # "$skip": "0",
        # "$top": "50",
        # "$orderby": "Short asc",
        "$filter": (
            f"Peryr eq '{year}' and Perid eq '{semester}' and Otjid eq '{course}'"
        ),
        "$select": ",".join(
            [
                "Otjid",
                "Points",
                "Name",
                "StudyContentDescription",
                "OrgText",
                "ZzAcademicLevel",  # Without this, ZzAcademicLevelText is wrong
                "ZzAcademicLevelText",
                "ZzSemesterNote",
                "Responsible",
                "Exams",
                "SmRelations",
                "SmPrereq",
            ]
        ),
        "$expand": ",".join(
            [
                "Responsible",
                "Exams",
                "SmRelations",
                "SmPrereq",
            ]
        ),
        # "$inlinecount": "allpages",
    }
    raw_data = send_request(f"SmObjectSet?{urllib.parse.urlencode(params)}")
    results = raw_data["d"]["results"]
    if len(results) != 1:
        raise RuntimeError(f"Invalid results for {course}: {raw_data}")

    return results[0]


@cache
def get_building_name(year: int, semester: int, room_id: str):
    params = {
        "sap-client": "700",
        "$select": ",".join(
            [
                "Building",
            ]
        ),
    }
    raw_data = send_request(
        f"GObjectSet(Otjid='{urllib.parse.quote(room_id)}',Peryr='{year}',Perid='{semester}')?{urllib.parse.urlencode(params)}"
    )
    building = raw_data["d"]["Building"]
    if not building:
        raise RuntimeError(f"Invalid building for room: {room_id}")

    building = re.sub(r"\s+", " ", building.strip())

    mapping = {
        "בנין אולמן": "אולמן",
        "בנין בורוביץ הנדסה אזרחית": "בורוביץ הנדסה אזרחית",
        "בנין דן קהאן": "דן קהאן",
        "בנין הנ' אוירונאוטית": "הנ' אוירונאוטית",
        "בניין אמרסון": "אמרסון",
        "בנין זיסאפל": "זיסאפל",
        "בנין להנדסת חמרים": "הנדסת חמרים",
        "בנין ליידי דייוס": "ליידי דייוס",
        "בנין למדעי המחשב": "מדעי המחשב",
        "בנין ע'ש אמדו": "אמדו",
        "בנין עש אמדו": "אמדו",
        "בנין ע'ש טאוב": "טאוב",
        "בנין ע'ש סגו": "סגו",
        "בנין עש סגו": "סגו",
        "בנין פישבך": "פישבך",
        "בנין פקולטה לרפואה": "פקולטה לרפואה",
        "בניין ננו-אלקטרוניקה": "ננו-אלקטרוניקה",
        "בניין ספורט": "ספורט",
    }

    for prefix_from, prefix_to in mapping.items():
        if building.startswith(prefix_from):
            return prefix_to + building[len(prefix_from) :]

    return building


def parse_staff_info(raw_schedule_item: dict) -> str:
    """Parse staff information from persons data."""
    staff = ""
    for person in raw_schedule_item["Persons"]["results"]:
        title = person["Title"].strip()
        if title and title != "-":
            staff += f"{title} "
        staff += f"{person['FirstName']} {person['LastName']}\n"
    return staff.rstrip("\n")


@dataclass(frozen=True)
class EventScheduleTime:
    weekday: int
    begin_time: str
    end_time: str


@dataclass
class EventScheduleInfo:
    repeating: bool
    building_and_room: tuple[str, int]
    person: str


def get_event_schedule_info(
    year: int, semester: int, event_schedule_id: str
) -> dict[EventScheduleTime, EventScheduleInfo]:
    params = {
        "sap-client": "700",
        "$filter": (
            f"Otjid eq '{event_schedule_id}' and Peryr eq '{year}' and Perid eq"
            f" '{semester}'"
        ),
        "$select": ",".join(
            [
                "Evdat",
                "Beguz",
                "Enduz",
                "Rooms/Otjid",
                "Rooms/Name",
                "Persons/Title",
                "Persons/FirstName",
                "Persons/LastName",
            ]
        ),
        "$expand": ",".join(
            [
                "Rooms",
                "Persons",
            ]
        ),
    }
    raw_data = send_request(f"EventScheduleSet?{urllib.parse.urlencode(params)}")
    results = raw_data["d"]["results"]

    @dataclass
    class EventIntermediateScheduleInfo:
        count: int = 0
        building_and_room: tuple[str, int] = ("", 0)
        person: str = ""

    event_schedule_items = defaultdict(EventIntermediateScheduleInfo)

    for result in results:
        date_raw = result["Evdat"]
        begin_raw = result["Beguz"]
        end_raw = result["Enduz"]
        if not date_raw or not begin_raw or not end_raw:
            raise RuntimeError(f"Missing date/time for {event_schedule_id}")

        date = sap_date_parse(date_raw)
        weekday = (date.weekday() + 1) % 7

        if match := re.fullmatch(r"PT(\d\d)H(\d\d)M00S", begin_raw):
            begin_time = f"{match.group(1)}:{match.group(2)}"
        else:
            raise RuntimeError(
                f"Invalid begin time for {event_schedule_id}: {begin_raw}"
            )

        if match := re.fullmatch(r"PT(\d\d)H(\d\d)M00S", end_raw):
            end_time = f"{match.group(1)}:{match.group(2)}"
        else:
            raise RuntimeError(f"Invalid end time for {event_schedule_id}: {end_raw}")

        weekday_and_time = EventScheduleTime(weekday, begin_time, end_time)
        event_schedule_item = event_schedule_items[weekday_and_time]
        event_schedule_item.count += 1
        event_schedule_item.person = parse_staff_info(result)

        rooms = result["Rooms"]["results"]

        buildings = set()
        room_numbers = set()
        for room in rooms:
            room_id = room["Otjid"]
            room_name = room["Name"]

            if match := re.fullmatch(r"(\d\d\d)-(\d\d\d\d)", room_name):
                building = get_building_name(year, semester, room_id)
                room_number = int(match.group(2))
                buildings.add(building)
                room_numbers.add(room_number)
            else:
                raise RuntimeError(
                    f"Invalid room name for {event_schedule_id}: {room_name}"
                )

        if len(buildings) == 1:
            building = buildings.pop()
            room_number = room_numbers.pop() if len(room_numbers) == 1 else 0
            building_and_room = (building, room_number)
            event_schedule_item.building_and_room = building_and_room

    # Mark times that appear more than half the average number of times.
    repeating_min_count = (13 if semester != 202 else 7) / 2

    event_schedule_info: dict[EventScheduleTime, EventScheduleInfo] = {}
    for time, info in event_schedule_items.items():
        event_schedule_info[time] = EventScheduleInfo(
            repeating=info.count > repeating_min_count,
            building_and_room=info.building_and_room,
            person=info.person,
        )

    return event_schedule_info


def parse_event_category(
    raw_schedule_item: dict,
    raw_schedule: dict,
    course_number: str,
    year: int,
    semester: int,
) -> str:
    """Parse and normalize the event category."""
    category = raw_schedule_item["CategoryText"]
    is_sport_course = re.fullmatch(r"03940[89]\d\d", course_number) is not None
    if is_sport_course:
        if category not in ["ספורט", "נבחרת ספורט"]:
            raise RuntimeError(f"Invalid category: {category}")
        category = raw_schedule_item["Name"]
        # Sometimes the item name is generic and the schedule group item
        # is more descriptive.
        if (
            re.match(r"ספורט חינוך גופני\s*-", category)
            or category == "ספורט נבחרות ספורט"
            or re.search(
                r"-\s*0*" + re.escape(course_number.lstrip("0")) + r"$",
                category,
            )
        ) and raw_schedule["Name"]:
            category = re.sub(r"^SE\d+\s*", "", raw_schedule["Name"])
    # Temporary (?) special case.
    elif (
        course_number == "00950219"
        and category == ""
        and raw_schedule_item["Name"].startswith("תרגיל")
    ):
        category = "תרגול"
    elif category not in ["הרצאה", "תרגול", "מעבדה", "פרויקט", "סמינר"]:
        raise RuntimeError(f"Invalid category: {category}")

    return category


def parse_room_info(
    raw_schedule_item: dict, year: int, semester: int
) -> Optional[tuple[str, int]]:
    """Parse room information and return building, room, and building_room_dict."""
    building_and_room = raw_schedule_item["RoomText"]
    if not building_and_room:
        return "", 0

    if building_and_room == "ראה פרטים":
        return None

    if match := re.fullmatch(r"(\d\d\d)-(\d\d\d\d)", building_and_room):
        building = get_building_name(year, semester, raw_schedule_item["RoomId"])
        room = int(match.group(2))
        return building, room
    else:
        raise RuntimeError(f"Invalid building and room: {building_and_room}")


def parse_date_and_time_string(date_and_time: str) -> EventScheduleTime:
    """Parse a single date and time string into weekday, begin time, end time."""
    match = re.fullmatch(
        r"(?:יום|יוֹם) (רִאשׁוֹ|ראשון|שני|שלישי|רביעי|חמישי|שישי|שבת)"
        r" (\d\d:\d\d)\s*-\s*(\d\d:\d\d)",
        date_and_time,
    )
    if not match:
        raise RuntimeError(f"Invalid date and time: {date_and_time}")

    day = match.group(1)
    day = "ראשון" if day == "רִאשׁוֹ" else day
    time_begin = match.group(2)
    time_end = match.group(3)
    days = [
        "ראשון",
        "שני",
        "שלישי",
        "רביעי",
        "חמישי",
        "שישי",
        "שבת",
    ]

    return EventScheduleTime(days.index(day), time_begin, time_end)


def parse_schedule_times(raw_schedule_item: dict) -> Optional[list[EventScheduleTime]]:
    """Parse schedule times from raw schedule item."""
    date_and_time_list = raw_schedule_item["ScheduleSummary"]
    if date_and_time_list != raw_schedule_item["ScheduleText"]:
        raise RuntimeError(
            f"Date and time mismatch: {date_and_time_list} !="
            f" {raw_schedule_item['ScheduleText']}"
        )

    if not date_and_time_list:
        return []

    if date_and_time_list in ["לֹא סָדִיר", "לא סדיר", "מועדי מפגשים"]:
        return None

    # Skip specific dates like:
    # "27.05.: 10:00-12:00".
    # "02.02., 03.02., 04.02., בהתאמה 08:00-17:00"
    # "06.10. 09:00-14:00, 12.10. 09:00-14:00, 15.10. 09:00-13:00"
    if re.fullmatch(
        r"(\d\d\.\d\d\.:? \d\d:\d\d-\d\d:\d\d, )+", date_and_time_list + ", "
    ) or re.fullmatch(
        r"(\d\d\.\d\d\., )+בהתאמה \d\d:\d\d-\d\d:\d\d", date_and_time_list
    ):
        return []

    # Clean up the date and time string.
    date_and_time_list = re.sub(r"^מ \d\d\.\d\d\., ", "", date_and_time_list)
    date_and_time_list = re.sub(r"^עד \d\d\.\d\d\., ", "", date_and_time_list)
    date_and_time_list = re.sub(
        r"^\d\d\.\d\d\. עד \d\d\.\d\d\., ", "", date_and_time_list
    )
    date_and_time_list = re.sub(r", יוצא מן הכלל: .*$", "", date_and_time_list)
    date_and_time_list = re.sub(r", הכל \d+ ימים$", "", date_and_time_list)
    date_and_time_list = [x.strip() for x in date_and_time_list.split(",")]

    return [parse_date_and_time_string(x) for x in date_and_time_list]


def reassign_event_ids(
    result: list[dict], year: int, semester: int, course_number: str
):
    """Reassign prettier event IDs based on groups."""
    # Make ids prettier by deriving them from groups.
    event_id_to_group = {}
    for event in result:
        groups = event_id_to_group.setdefault(event["מס."], [])
        if event["קבוצה"] not in groups:
            groups.append(event["קבוצה"])

    assigned_ids = {}
    new_ids_events = {}
    for event in result:
        old_id = event["מס."]

        if old_id in assigned_ids:
            event["מס."] = assigned_ids[old_id]
            continue

        if len(event_id_to_group[old_id]) == 1:
            new_id = event_id_to_group[old_id][0]
            fallback_new_id = None
        else:
            new_id = (event["קבוצה"] // 10) * 10
            fallback_new_id = event_id_to_group[old_id][0]

        while new_id in assigned_ids.values() and not (
            new_ids_events[new_id][0]["קבוצה"] == event["קבוצה"]
            and all(x["סוג"] != event["סוג"] for x in new_ids_events[new_id])
        ):
            if fallback_new_id is not None:
                new_id = fallback_new_id
                fallback_new_id = None
            else:
                print(
                    f"Warning: [{year}/{semester}/{course_number}] Duplicate id"
                    f" {new_id} for {event}: {assigned_ids}"
                )
                new_id += 100

        assigned_ids[old_id] = new_id
        event["מס."] = new_id

        new_ids_events.setdefault(new_id, []).append(event)


def validate_event_consistency(result: list[dict]):
    """Validate that events of same category and id are consistent across groups."""
    for category in set(x["סוג"] for x in result):
        for event_id in set(x["מס."] for x in result if x["סוג"] == category):
            events_same_category_and_id = [
                x for x in result if x["סוג"] == category and x["מס."] == event_id
            ]
            event_groups = set(x["קבוצה"] for x in events_same_category_and_id)

            events_grouped = set()
            for group in event_groups:
                events_grouped.add(
                    frozenset(
                        [
                            tuple({**x, "קבוצה": None}.items())
                            for x in events_same_category_and_id
                            if x["קבוצה"] == group
                        ]
                    )
                )

            if len(events_grouped) != 1:
                raise RuntimeError(
                    f"Invalid events for category {category} and id {event_id}:"
                    f" {events_grouped}"
                )


def get_course_schedule(year: int, semester: int, course_number: str):
    """Get the schedule for a course."""
    params = {
        "sap-client": "700",
        "$select": ",".join(
            [
                "ZzSeSeqnr",
                "Name",
                "EObjectSet/Otjid",
                "EObjectSet/CategoryText",
                "EObjectSet/Name",
                "EObjectSet/RoomText",
                "EObjectSet/RoomId",
                "EObjectSet/ScheduleSummary",
                "EObjectSet/ScheduleText",
                "EObjectSet/Persons/Title",
                "EObjectSet/Persons/FirstName",
                "EObjectSet/Persons/LastName",
            ]
        ),
        "$expand": ",".join(
            [
                "EObjectSet",
                "EObjectSet/Persons",
            ]
        ),
    }
    raw_data = send_request(
        f"SmObjectSet(Otjid='SM{course_number}',Peryr='{year}',Perid='{semester}',ZzCgOtjid='',ZzPoVersion='',ZzScOtjid='')/SeObjectSet?{urllib.parse.urlencode(params)}",
        allow_empty=True,
    )
    raw_schedule_results = raw_data["d"]["results"]
    if len(raw_schedule_results) == 0:
        return []

    result = []

    def raw_schedule_sort_key(raw_schedule):
        # Sort by group id in ascending order, but place 0 groups at the end.
        group_id = int(raw_schedule["ZzSeSeqnr"])
        return group_id == 0, group_id

    for raw_schedule in sorted(raw_schedule_results, key=raw_schedule_sort_key):
        group_id = int(raw_schedule["ZzSeSeqnr"])

        raw_schedule_items = raw_schedule["EObjectSet"]["results"]
        for raw_schedule_item in raw_schedule_items:
            retrieved_event_schedule_info = None

            def event_schedule_info():
                nonlocal retrieved_event_schedule_info
                if retrieved_event_schedule_info is None:
                    retrieved_event_schedule_info = get_event_schedule_info(
                        year, semester, raw_schedule_item["Otjid"]
                    )
                return retrieved_event_schedule_info

            category = parse_event_category(
                raw_schedule_item, raw_schedule, course_number, year, semester
            )

            building_and_room = parse_room_info(raw_schedule_item, year, semester)

            staff = parse_staff_info(raw_schedule_item)
            event_id = raw_schedule_item["Otjid"]

            date_and_time_list = parse_schedule_times(raw_schedule_item)
            if date_and_time_list is None:
                date_and_time_list = [
                    x
                    for x in event_schedule_info().keys()
                    if event_schedule_info()[x].repeating
                ]

            if not date_and_time_list:
                continue

            for date_and_time in date_and_time_list:
                if date_and_time.weekday == 6:
                    print(
                        f"Warning: [{year}/{semester}/{course_number}] Skipping event"
                        f" on Saturday: {date_and_time}"
                    )
                    continue

                days = [
                    "ראשון",
                    "שני",
                    "שלישי",
                    "רביעי",
                    "חמישי",
                    "שישי",
                ]
                day = days[date_and_time.weekday]

                time = f"{date_and_time.begin_time} - {date_and_time.end_time}"

                # A workaround for buggy schedule entries.
                if re.fullmatch(r"0(\d):0\d - 0(\1):0\d|00:0[1-9] - 01:00", time):
                    print(
                        f"Warning: [{year}/{semester}/{course_number}] Buggy date and"
                        f" time: {date_and_time}"
                    )
                    continue

                if building_and_room:
                    building, room = building_and_room
                elif date_and_time in event_schedule_info():
                    building, room = event_schedule_info()[
                        date_and_time
                    ].building_and_room
                else:
                    building, room = "", 0

                if not staff and date_and_time in event_schedule_info():
                    event_schedule_person = event_schedule_info()[date_and_time].person
                    if event_schedule_person:
                        print(
                            f"Warning: [{year}/{semester}/{course_number}] Missing"
                            " staff info and schedule info has it:"
                            f" {event_schedule_person}"
                        )

                result_item = {
                    "קבוצה": group_id,
                    "סוג": category,
                    "יום": day,
                    "שעה": time,
                    "בניין": building,
                    "חדר": room,
                    "מרצה/מתרגל": staff,
                    "מס.": event_id,
                }

                if result_item not in result:
                    result.append(result_item)
                else:
                    print(
                        f"Warning: [{year}/{semester}/{course_number}] Duplicate event:"
                        f" {result_item}"
                    )

    reassign_event_ids(result, year, semester, course_number)
    validate_event_consistency(result)

    return result


def get_exam_date_time(exam_data: list[dict[str, Any]], exam_category: str):
    if len(set(x["ZzExamOfferGuid"] for x in exam_data if x["ZzExamOfferGuid"])) != len(
        exam_data
    ):
        raise RuntimeError(f"Duplicate exam ids: {exam_data}")

    # Make sure that each item is either root or has a parent which is root,
    # i.e. no more than one level.
    root_exam_ids = [
        x["ZzExamOfferGuid"] for x in exam_data if not x["ZzExamOfferParentGuid"]
    ]
    if any(
        x["ZzExamOfferParentGuid"] and x["ZzExamOfferParentGuid"] not in root_exam_ids
        for x in exam_data
    ):
        raise RuntimeError(f"Invalid parent exam: {exam_data}")

    # Sort by the order of root exams, place root items first.
    def exam_data_sort_key(exam):
        id = exam["ZzExamOfferParentGuid"]
        if not id:
            id = exam["ZzExamOfferGuid"]
        return root_exam_ids.index(id), exam["ZzExamOfferParentGuid"] != ""

    class ExamDate(typing.NamedTuple):
        date: str
        notes: str

    class ExamDateTime(typing.NamedTuple):
        date: str
        time: str
        notes: str

    result_items: list[ExamDateTime] = []
    dates_with_time: set[ExamDate] = set()

    for exam in sorted(exam_data, key=exam_data_sort_key):
        if exam["CategoryCode"] != exam_category:
            if exam["CategoryCode"] not in ["FI", "FB", "MI", "M2", "M3"]:
                raise RuntimeError(f"Invalid category: {exam['CategoryCode']}")
            continue

        date_raw = exam["ExamDate"]
        if not date_raw:
            continue

        date = sap_date_parse(date_raw).strftime("%d-%m-%Y")

        time_begin_raw = exam["ExamBegTime"]
        if match := re.fullmatch(r"PT(\d\d)H(\d\d)M\d\dS", time_begin_raw):
            time_begin = match.group(1) + ":" + match.group(2)
        else:
            raise RuntimeError(f"Invalid time: {time_begin_raw}")

        time_end_raw = exam["ExamEndTime"]
        if match := re.fullmatch(r"PT(\d\d)H(\d\d)M\d\dS", time_end_raw):
            time_end = match.group(1) + ":" + match.group(2)
        else:
            raise RuntimeError(f"Invalid time: {time_end_raw}")

        notes = exam["ZzSeComment"]

        time = f"{time_begin} - {time_end}"
        if exam["ZzExamOfferParentGuid"] == "" or time == "00:00 - 00:00":
            time = ""

        if time:
            dates_with_time.add(ExamDate(date=date, notes=notes))

        result_items.append(ExamDateTime(date=date, time=time, notes=notes))

    # Remove dates that also have items with time.
    result_items = [
        x
        for x in result_items
        if x.time or ExamDate(date=x.date, notes=x.notes) not in dates_with_time
    ]

    # Remove duplicates while keeping order.
    result_items = list(dict.fromkeys(result_items))

    # Move items without notes to top.
    result_items.sort(key=lambda x: not x.notes, reverse=True)

    # Format.
    result_strings = []
    for result_item in result_items:
        result_string = result_item.date
        if result_item.time:
            result_string += f" {result_item.time}"
        if result_item.notes:
            result_string += f" ({result_item.notes})"
        result_strings.append(result_string)

    return "\n".join(result_strings)


def get_adjoining_courses(semester_notes: str):
    parts = re.split(
        r"^(?:מקצוע צמוד|מקצועות צמודים):",
        semester_notes,
        maxsplit=1,
        flags=re.MULTILINE,
    )
    if len(parts) == 1:
        return []

    p = r"מקצוע צמוד|מקצועות צמודים"

    if re.search(p, parts[0]):
        raise RuntimeError(f"Unexpected adjoint content: {parts[0]}")

    if re.search(p, parts[1]):
        raise RuntimeError(f"Unexpected adjoint content: {parts[1]}")

    content = parts[1].strip()

    courses = []

    if match := re.match(r"\d{5,8}(\s*,\s*\d{5,8})*$", content, flags=re.MULTILINE):
        courses = [x.strip() for x in match.group(0).split(",")]
    elif match := re.match(r"\d{5,8}(\s+או\s+\d{5,8})+$", content, flags=re.MULTILINE):
        courses = [x.strip() for x in match.group(0).split("או")]
    elif match := re.match(
        r"(.*?)(?:\.$|\.\n|\n\n|\n(?=[^\n:]+:)|$)", content, flags=re.DOTALL
    ):
        for adjoining_course in re.split(r",|\s+או\s+", match.group(1)):
            adjoining_course = adjoining_course.strip()

            # A course number, possibly followed by the course name.
            match = re.fullmatch(r"(\d{5,8})(\s.*)?", adjoining_course)
            if not match:
                raise RuntimeError(f"Invalid adjoining course: {adjoining_course}")

            adjoining_course_number = match.group(1)
            adjoining_course_name = match.group(2)

            if adjoining_course_name and re.search(r"\d{5,8}", adjoining_course_name):
                raise RuntimeError(
                    "Adjoining course name contains a course number:"
                    f" {adjoining_course_name}"
                )

            courses.append(adjoining_course_number)
    else:
        raise RuntimeError(f"Unsupported adjoint content: {content}")

    result = []

    for course in courses:
        if len(course) <= 6:
            course = course.zfill(6)
            course = to_new_course_number(course)
        else:
            course = course.zfill(8)

        result.append(course)

    return result


def get_course_full_data(year: int, semester: int, course_number: str):
    sap_course = get_sap_course(year, semester, course_number)

    course_number = sap_course["Otjid"]
    if course_number.startswith("SM"):
        course_number = course_number.removeprefix("SM")
    else:
        raise RuntimeError(f"Invalid course number: {course_number}")

    course_name = re.sub(r"\s+", " ", sap_course["Name"].strip())

    points = sap_course["Points"]
    points = re.sub(r"(\.[1-9]+)0+$", r"\1", points)
    points = re.sub(r"\.0+$", r"", points)

    responsible = ""
    for person in sap_course["Responsible"]["results"]:
        responsible += f"{person['Title']} {person['FirstName']} {person['LastName']}\n"
    responsible = responsible.rstrip("\n")

    rel = []
    rel_including = []
    rel_included = []
    for rel_item in sap_course["SmRelations"]["results"]:
        rel_course_number = rel_item["Otjid"].removeprefix("SM")
        if rel_item["ZzRelationshipKey"] == "AZEC":
            rel.append(rel_course_number)
        elif rel_item["ZzRelationshipKey"] == "AZCC":
            rel_including.append(rel_course_number)
        elif rel_item["ZzRelationshipKey"] == "BZCC":
            rel_included.append(rel_course_number)
        elif rel_item["ZzRelationshipKey"] == "AZID":
            # How is it different than AZEC? In previous data they were both in
            # the same entry.
            rel.append(rel_course_number)
        else:
            raise RuntimeError(f"Invalid relationship: {rel_item['ZzRelationshipKey']}")

    prereq = ""
    last_prereq_item = None
    for prereq_item in sap_course["SmPrereq"]["results"]:
        # In case of a buggy entry with two consecutive course ids, add a space.
        if (
            last_prereq_item
            and last_prereq_item["ModuleId"].lstrip("0")
            and not last_prereq_item["Operator"]
            and not prereq_item["Bracket"]
            and prereq_item["ModuleId"].lstrip("0")
        ):
            prereq += " "

        prereq += prereq_item["Bracket"]
        if prereq_item["ModuleId"].lstrip("0"):
            prereq += prereq_item["ModuleId"]
        if prereq_item["Operator"] == "AND":
            prereq += f" ו-"
        elif prereq_item["Operator"] == "OR":
            prereq += f" או "
        elif prereq_item["Operator"]:
            raise RuntimeError(f"Invalid operator: {prereq_item['Operator']}")
        last_prereq_item = prereq_item
    prereq = re.sub(r"\((\d+)\)", r"\1", prereq)
    prereq = re.sub(r"^\(([^()]+)\)$", r"\1", prereq)

    adjoining = get_adjoining_courses(sap_course["ZzSemesterNote"])

    exam_data = sap_course["Exams"]["results"]

    general = {
        "מספר מקצוע": course_number,
        "שם מקצוע": course_name,
        "סילבוס": sap_course["StudyContentDescription"],
        "פקולטה": sap_course["OrgText"],
        "מסגרת לימודים": sap_course["ZzAcademicLevelText"],
    }

    if prereq:
        general["מקצועות קדם"] = prereq

    if adjoining:
        general["מקצועות צמודים"] = " ".join(adjoining)

    if rel:
        general["מקצועות ללא זיכוי נוסף"] = " ".join(rel)

    if rel_including:
        general["מקצועות ללא זיכוי נוסף (מכילים)"] = " ".join(rel_including)

    if rel_included:
        general["מקצועות ללא זיכוי נוסף (מוכלים)"] = " ".join(rel_included)

    general.update(
        {
            "נקודות": points,
            "אחראים": responsible,
            "הערות": sap_course["ZzSemesterNote"],
        }
    )

    exams = {
        "מועד א": get_exam_date_time(exam_data, "FI"),
        "מועד ב": get_exam_date_time(exam_data, "FB"),
        "מועד ג": "",  # TODO
        "בוחן מועד א": get_exam_date_time(exam_data, "MI"),
        "בוחן מועד ב": get_exam_date_time(exam_data, "M2"),
        "בוחן מועד ג": get_exam_date_time(exam_data, "M3"),
        "בוחן מועד ד": "",  # TODO
        "בוחן מועד ה": "",  # TODO
        "בוחן מועד ו": "",  # TODO
    }

    for exam, exam_date_time in exams.items():
        if exam_date_time:
            general[exam] = exam_date_time

    for _ in range(20):
        try:
            schedule = get_course_schedule(year, semester, course_number)
            break
        except Exception as e:
            # A temporary workaround for a specific buggy course with
            # inconsistent schedule data - SAP returns varying data across calls
            # for this course.
            buggy_course = (2025, 201, "01040013")
            msg = "Invalid events for category הרצאה and id 10"
            if (year, semester, course_number) == buggy_course and msg in str(e):
                print(
                    f"Warning: [{year}/{semester}/{course_number}] Retrying schedule"
                    " for known buggy course"
                )
                continue
            raise
    else:
        raise RuntimeError(f"Gave up retrying buggy schedule")

    return {
        "general": general,
        "schedule": schedule,
    }


def pool_init(proxies):
    session.proxies = proxies


def get_course_full_data_star(args):
    try:
        return get_course_full_data(*args)
    except Exception:
        print(f"Failed to get course data for {args}", flush=True)
        raise


def postprocess(result: list[dict], output_file: Path):
    unprocessed_file = output_file.with_stem(f"{output_file.stem}.unfiltered")
    output_file.rename(unprocessed_file)

    result = result.copy()
    for item in result:
        new_schedule = []
        for s in item["schedule"]:
            if s["קבוצה"] in [
                # סינים (סטודנטים סינים שלומדים בסין).
                77,
                # לימודי חוץ. זו קבוצה פיקטיבית.
                69,
                # יש את זה רק במושגי יסוד במתמטיקה, מדובר על תוכנית אודיסאה
                # של תלמידי תיכון שלומדים בטכניון.
                # 40,
                # בינלאומי.
                # 80,
                86,
            ]:
                continue
            new_schedule.append(s)

        # Only replace if the new schedule is non-empty. Otherwise, it might be
        # a course specifically for international students or similar.
        if len(new_schedule) > 0:
            item["schedule"] = new_schedule

    with output_file.open("w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)

    return result


def check_lost_schedules(
    year: int, semester: int, result: list[dict], prev_output_file: Path
):
    """Reject a result in which many courses lost their schedule.

    The server sometimes returns empty schedules for some or all courses of a
    semester without any error. Legitimate updates remove only a few.
    """
    if not prev_output_file.exists():
        return

    with prev_output_file.open(encoding="utf-8") as f:
        prev_result = json.load(f)

    def courses_with_schedule(courses: list[dict]):
        return {x["general"]["מספר מקצוע"] for x in courses if x["schedule"]}

    prev_scheduled = courses_with_schedule(prev_result)
    lost = prev_scheduled - courses_with_schedule(result)
    max_lost = max(5, len(prev_scheduled) * 0.02)
    if len(lost) > max_lost:
        raise RuntimeError(
            f"[{year}/{semester}] {len(lost)} of {len(prev_scheduled)} courses lost"
            f" their schedule since the previous output, expected at most"
            f" {int(max_lost)}"
        )


def run(
    year: int,
    semester: int,
    output_file: Path,
    min_js_output_file: Optional[Path] = None,
    run_postprocessing: bool = False,
):
    print(f"Fetching data for {year}-{semester}...")

    course_numbers = sorted(get_sap_course_numbers(year, semester))

    with Pool(
        POOL_CONCURRENT_PROCESSES, initializer=pool_init, initargs=(session.proxies,)
    ) as pool:
        args = list(
            zip(
                repeat(year),
                repeat(semester),
                course_numbers,
            )
        )
        result = list(tqdm(pool.imap(get_course_full_data_star, args), total=len(args)))

    check_lost_schedules(year, semester, result, output_file)

    all_schedules_missing = all(len(x["schedule"]) == 0 for x in result)

    with output_file.open("w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)

    if run_postprocessing:
        result = postprocess(result, output_file)

    if min_js_output_file:
        with min_js_output_file.open("w", encoding="utf-8") as f:
            f.write("var courses_from_rishum = ")
            json.dump(result, f, ensure_ascii=False)

    return {
        "all_schedules_missing": all_schedules_missing,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("year_and_semester")
    parser.add_argument("output_file")
    parser.add_argument("--min-js-output-file", default=None)
    parser.add_argument("--last-semesters-output-file", default=None)
    parser.add_argument("--run-postprocessing", action="store_true")
    parser.add_argument("--proxy-server", default=None)
    args = parser.parse_args()

    # Fiddler: http://127.0.0.1:8888
    # Tor: socks5://127.0.0.1:9050
    if args.proxy_server:
        session.proxies = {
            "http": args.proxy_server,
            "https": args.proxy_server,
        }

    year_and_semester = args.year_and_semester.split("-")
    if len(year_and_semester) != 2:
        raise RuntimeError(f"Invalid year_and_semester: {year_and_semester}")

    start = time.time()

    if year_and_semester[0] == "last":
        last_semesters = get_last_semesters()

        # The server sometimes returns only a few stale semesters. Reject a short
        # list, and never regress past the previous output.
        problems = []
        if len(last_semesters) < 3:
            problems.append(
                f"Expected at least 3 semesters, got {len(last_semesters)}"
            )
        if args.last_semesters_output_file and last_semesters:
            prev_path = Path(args.last_semesters_output_file)
            if prev_path.exists():
                with prev_path.open(encoding="utf-8") as f:
                    prev_newest = max((s["year"], s["semester"]) for s in json.load(f))
                newest = (last_semesters[0]["year"], last_semesters[0]["semester"])
                if newest < prev_newest:
                    problems.append(
                        "Newest semester {}-{} is older than the previous newest"
                        " semester {}-{}".format(*newest, *prev_newest)
                    )
        if problems:
            fetched = ", ".join(f"{s['year']}-{s['semester']}" for s in last_semesters)
            raise RuntimeError(
                f"Unexpected semesters from server: {fetched or 'none'}\n"
                + "\n".join(f"- {p}" for p in problems)
            )

        semester_count = int(year_and_semester[1])
        last_semesters = last_semesters[:semester_count]

        if args.last_semesters_output_file:
            with Path(args.last_semesters_output_file).open("w", encoding="utf-8") as f:
                json.dump(last_semesters, f, indent=2, ensure_ascii=False)

        results = []

        for last_semester in last_semesters:
            year = last_semester["year"]
            semester = last_semester["semester"]
            output_file = Path(args.output_file.format(year=year, semester=semester))
            min_js_output_file = (
                Path(args.min_js_output_file.format(year=year, semester=semester))
                if args.min_js_output_file
                else None
            )
            result = run(
                year, semester, output_file, min_js_output_file, args.run_postprocessing
            )
            results.append(result)

        # If all semesters are missing, probably something is wrong with the
        # server, raise an error.
        if all(result["all_schedules_missing"] for result in results):
            raise RuntimeError("All schedules are missing")
    else:
        year = int(year_and_semester[0])
        semester = int(year_and_semester[1])
        output_file = Path(args.output_file)
        min_js_output_file = (
            Path(args.min_js_output_file) if args.min_js_output_file else None
        )
        run(year, semester, output_file, min_js_output_file, args.run_postprocessing)

    end = time.time()
    print(f"Completed in {(end - start) / 60:.2f} minutes")


if __name__ == "__main__":
    main()
