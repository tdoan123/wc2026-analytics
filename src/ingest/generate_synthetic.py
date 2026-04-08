import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta
import yaml
import os

fake = Faker()

def load_config(config_path="config/pipeline_config.yaml"):
    with open(config_path, "r") as f:
        return yaml.safe_load(f)

def get_played_matches(current_date, match_results, matches):
    """Return only matches that have been played as of current_date."""
    current_dt = datetime.strptime(current_date, "%Y-%m-%d")
    played = []
    for m in matches:
        match_dt = datetime.strptime(m["date"], "%Y-%m-%d")
        if match_dt <= current_dt and m["match_id"] in match_results:
            played.append({**m, "result": match_results[m["match_id"]]})
    return played

def get_canada_momentum(played_matches):
    """
    Returns a spending multiplier based on Canada's recent results.
    Win = +30%, Loss = -15%, Draw = no change.
    """
    multiplier = 1.0
    for m in played_matches:
        teams = [m.get("home_team"), m.get("away_team")]
        if "Canada" not in teams:
            continue
        result = m["result"]
        is_home = m.get("home_team") == "Canada"
        canada_goals = result["home"] if is_home else result["away"]
        opp_goals = result["away"] if is_home else result["home"]
        if canada_goals > opp_goals:
            multiplier *= 1.30
        elif canada_goals < opp_goals:
            multiplier *= 0.85
    return multiplier

def generate_fans(num_fans, base_camps, seed):
    random.seed(seed)
    Faker.seed(seed)

    # Nationality distribution from brief
    nationality_pool = (
        ["Canadian"] * 40 +
        ["Belgian"] * 10 +
        ["Australian"] * 8 +
        ["Qatari"] * 5 +
        ["Swiss"] * 5 +
        ["Egyptian"] * 5 +
        ["New Zealander"] * 5 +
        ["Other"] * 22
    )

    # Map nationality → base camp city
    base_camp_map = {bc["team"]: bc["base_city"] for bc in base_camps}
    nationality_to_team = {
        "Canadian": "Canada", "Belgian": "Belgium",
        "Australian": "Australia", "Qatari": "Qatar",
        "Swiss": "Switzerland", "Egyptian": "Egypt",
        "New Zealander": "New Zealand"
    }
    travel_type_map = {bc["team"]: bc["travel_type"] for bc in base_camps}

    rows = []
    for i in range(num_fans):
        nationality = random.choice(nationality_pool)
        team = nationality_to_team.get(nationality)
        base_camp_city = base_camp_map.get(team, "Unknown")
        travel_type = travel_type_map.get(team, "Fly_in")

        age = random.randint(18, 65)
        if age < 26:
            age_group = "18-25"
        elif age < 36:
            age_group = "26-35"
        elif age < 51:
            age_group = "36-50"
        else:
            age_group = "51+"

        rows.append({
            "fan_id": f"FAN_{i+1:05d}",
            "name": fake.name(),
            "email": fake.email(),
            "nationality": nationality,
            "age": age,
            "age_group": age_group,
            "city": fake.city(),
            "membership_tier": random.choices(
                ["Free", "Silver", "Gold", "Platinum"],
                weights=[50, 30, 15, 5]
            )[0],
            "signup_date": fake.date_between(
                start_date="-2y", end_date="today"
            ).isoformat(),
            "base_camp_city": base_camp_city,
            "travel_type": travel_type,
        })
    return pd.DataFrame(rows)


def generate_tickets(fans_df, played_matches, config, seed, canada_momentum):
    random.seed(seed + 1)
    num_tickets = config["data_generation"]["num_tickets"]
    fan_ids = fans_df["fan_id"].tolist()

    stage_multiplier = {"Group Stage": 1.0, "Round of 32": 1.3, "Round of 16": 1.5}
    price_ranges = {
        "Standard": (150, 350),
        "Premium": (400, 800),
        "VIP": (1000, 2500)
    }

    rows = []
    for i in range(num_tickets):
        fan_id = random.choice(fan_ids)
        fan_row = fans_df[fans_df["fan_id"] == fan_id].iloc[0]

        match = random.choice(played_matches) if played_matches else None
        if not match:
            continue

        seat_cat = random.choices(
            ["Standard", "Premium", "VIP"],
            weights=[65, 25, 10]
        )[0]

        low, high = price_ranges[seat_cat]
        multiplier = stage_multiplier.get(match.get("stage", "Group Stage"), 1.0)

        # Canada matches cost more (highest demand)
        if "Canada" in [match.get("home_team"), match.get("away_team")]:
            multiplier *= 1.2

        # Canadian fan momentum effect on spend
        if fan_row["nationality"] == "Canadian":
            multiplier *= canada_momentum

        price = round(random.uniform(low, high) * multiplier, 2)

        purchase_date = datetime.strptime(match["date"], "%Y-%m-%d") - timedelta(
            days=random.randint(0, 30)
        )

        rows.append({
            "ticket_id": f"TKT_{i+1:06d}",
            "fan_id": fan_id,
            "match_id": match["match_id"],
            "price": price,
            "seat_category": seat_cat,
            "purchase_channel": random.choices(
                ["Online", "BoxOffice", "App"],
                weights=[55, 20, 25]
            )[0],
            "purchase_date": purchase_date.strftime("%Y-%m-%d"),
        })

    return pd.DataFrame(rows)

def generate_venue_visits(fans_df, played_matches, config, seed):
    random.seed(seed + 2)
    num_visits = config["data_generation"]["num_venue_visits"]
    fan_ids = fans_df["fan_id"].tolist()

    venues = [
        "BC_Place", "PNE_Fan_Festival", "Shipyards_Soccer_House",
        "Granville_Street", "Surrey_Fan_Zone", "Science_World", "UBC_Training"
    ]
    activities_pool = [
        "watch_match", "eat", "drink", "merch_purchase", "photo_op", "watch_training"
    ]

    rows = []
    for i in range(num_visits):
        fan_id = random.choice(fan_ids)
        fan_row = fans_df[fans_df["fan_id"] == fan_id].iloc[0]

        # Venue weights shift based on nationality
        if fan_row["nationality"] == "Canadian":
            weights = [25, 15, 20, 20, 10, 5, 5]
        elif fan_row["membership_tier"] in ["VIP", "Platinum"]:
            weights = [30, 10, 5, 35, 10, 5, 5]
        else:
            weights = [30, 20, 10, 20, 10, 5, 5]

        venue = random.choices(venues, weights=weights)[0]
        num_activities = random.randint(1, 3)
        activities = random.sample(activities_pool, num_activities)

        if played_matches:
            match = random.choice(played_matches)
            visit_date = match["date"]
        else:
            visit_date = "2026-06-13"

        rows.append({
            "visit_id": f"VIS_{i+1:06d}",
            "fan_id": fan_id,
            "venue": venue,
            "visit_date": visit_date,
            "arrival_time": f"{random.randint(10, 21):02d}:{random.choice(['00','15','30','45'])}",
            "dwell_minutes": random.randint(30, 240),
            "activities": ",".join(activities),
        })
    return pd.DataFrame(rows)


def generate_transit(fans_df, played_matches, config, seed):
    random.seed(seed + 3)
    num_records = config["data_generation"]["num_transit_records"]
    fan_ids = fans_df["fan_id"].tolist()

    rows = []
    for i in range(num_records):
        fan_id = random.choice(fan_ids)
        fan_row = fans_df[fans_df["fan_id"] == fan_id].iloc[0]

        # Belgian fans more likely to arrive by coach from Seattle
        if fan_row["nationality"] == "Belgian":
            mode = random.choices(
                ["SkyTrain", "Bus", "SeaBus", "Coach_from_Seattle", "Car"],
                weights=[20, 10, 5, 40, 25]
            )[0]
        else:
            mode = random.choices(
                ["SkyTrain", "Bus", "SeaBus", "Coach_from_Seattle", "Car"],
                weights=[50, 25, 10, 5, 10]
            )[0]

        if played_matches:
            match = random.choice(played_matches)
            trip_date = match["date"]
        else:
            trip_date = "2026-06-13"

        rows.append({
            "transit_id": f"TRN_{i+1:06d}",
            "fan_id": fan_id,
            "date": trip_date,
            "mode": mode,
            "origin_station": fake.city(),
            "destination_station": fake.city(),
            "trip_time_minutes": random.randint(10, 120),
        })
    return pd.DataFrame(rows)


def generate_spending(fans_df, played_matches, config, seed, canada_momentum):
    random.seed(seed + 4)
    num_records = config["data_generation"]["num_spending_records"]
    fan_ids = fans_df["fan_id"].tolist()

    categories = ["Restaurant", "Bar", "Hotel", "Retail", "Merch", "Transit"]

    rows = []
    for i in range(num_records):
        fan_id = random.choice(fan_ids)
        fan_row = fans_df[fans_df["fan_id"] == fan_id].iloc[0]

        category = random.choice(categories)
        base_amount = random.uniform(15, 300)

        # Fly-in fans spend more on hotels
        if fan_row["travel_type"] == "Fly_in" and category == "Hotel":
            base_amount *= 2.5
        # Drive-in fans spend more on transit/fuel
        elif fan_row["travel_type"] == "Drive_in" and category == "Transit":
            base_amount *= 1.8
        # Canadian fan momentum affects spending
        if fan_row["nationality"] == "Canadian":
            base_amount *= canada_momentum

        if played_matches:
            match = random.choice(played_matches)
            spend_date = match["date"]
        else:
            spend_date = "2026-06-13"

        rows.append({
            "spend_id": f"SPD_{i+1:06d}",
            "fan_id": fan_id,
            "date": spend_date,
            "venue_area": random.choice([
                "Downtown", "East Vancouver", "North Vancouver", "Surrey", "UBC"
            ]),
            "merchant_category": category,
            "amount": round(base_amount, 2),
            "payment_method": random.choices(
                ["Contactless", "Cash", "Credit"],
                weights=[55, 15, 30]
            )[0],
        })
    return pd.DataFrame(rows)


def generate_all(current_date, match_results, config_path="config/pipeline_config.yaml"): 
    config = load_config(config_path)
    seed = config["data_generation"]["random_seed"]
    matches = config["vancouver_matches"]
    base_camps = config["team_base_camps"]
    output_dir = config["paths"]["raw"]

    os.makedirs(output_dir, exist_ok=True)

    played_matches = get_played_matches(current_date, match_results, matches)
    canada_momentum = get_canada_momentum(played_matches)

    print(f"Generating data for date: {current_date}")
    print(f"Played matches: {len(played_matches)}")
    print(f"Canada momentum multiplier: {canada_momentum:.2f}")

    fans_df = generate_fans(config["data_generation"]["num_fans"], base_camps, seed)
    tickets_df = generate_tickets(fans_df, played_matches, config, seed, canada_momentum)
    visits_df = generate_venue_visits(fans_df, played_matches, config, seed)
    transit_df = generate_transit(fans_df, played_matches, config, seed)
    spending_df = generate_spending(fans_df, played_matches, config, seed, canada_momentum)

    fans_df.to_csv(f"{output_dir}/fans.csv", index=False)
    tickets_df.to_csv(f"{output_dir}/ticket_purchases.csv", index=False)
    visits_df.to_csv(f"{output_dir}/venue_visits.csv", index=False)
    transit_df.to_csv(f"{output_dir}/transit_usage.csv", index=False)
    spending_df.to_csv(f"{output_dir}/merchant_spending.csv", index=False)

    print(f"✓ fans.csv: {len(fans_df):,} rows")
    print(f"✓ ticket_purchases.csv: {len(tickets_df):,} rows")
    print(f"✓ venue_visits.csv: {len(visits_df):,} rows")
    print(f"✓ transit_usage.csv: {len(transit_df):,} rows")
    print(f"✓ merchant_spending.csv: {len(spending_df):,} rows")

    return {
        "fans": fans_df, "tickets": tickets_df, "visits": visits_df,
        "transit": transit_df, "spending": spending_df
    }


if __name__ == "__main__":
    generate_all(
        current_date="2026-06-18",
        match_results={
            "VAN01": {"home": 2, "away": 1},
            "VAN02": {"home": 2, "away": 1},
        }
    )