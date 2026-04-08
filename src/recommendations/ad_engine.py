import os
import yaml
import json
import pandas as pd
from datetime import datetime
from sponsor_report import generate_report

def load_sponsors():
    with open("config/sponsors.yaml", "r") as f:
        return yaml.safe_load(f)["sponsors"]

def match_sponsor_to_rules(sponsor, rules_df):
    target_keywords = sponsor.get("target_segments", [])
    if "all" in target_keywords:
        target_keywords = ["Venue", "Ticket", "Age", "Transit", "Travel", "Activity"] # Match anything generic
        
    preferred_venues = sponsor.get("preferred_venues", [])
    
    # We want to find rules where antecedents OR consequents mention our target_segments
    matched_rules = []
    
    for _, rule in rules_df.iterrows():
        ant = str(rule["antecedents"])
        con = str(rule["consequents"])
        combined_text = ant + " " + con
        
        # Check segment overlap
        segment_overlap = any(kw.lower() in combined_text.lower() for kw in target_keywords)
        # Check venue overlap
        venue_overlap = any("Venue_"+v.lower() in combined_text.lower() for v in preferred_venues) if "all" not in preferred_venues else True
        
        if segment_overlap or venue_overlap:
            matched_rules.append(rule)
            
    if not matched_rules:
        return pd.DataFrame()
        
    sponsor_rules = pd.DataFrame(matched_rules)
    # Sort by actionable score (confidence * lift)
    sponsor_rules = sponsor_rules.sort_values(by="actionable_score", ascending=False)
    return sponsor_rules

def process_recommendations():
    print("Initializing Ad Recommendation Engine...")
    os.makedirs("output/reports", exist_ok=True)
    
    rules_path = "output/analytics/association_rules.csv"
    if not os.path.exists(rules_path):
        print(f"Error: Could not find {rules_path}. Run analytics layer first.")
        return
        
    rules_df = pd.read_csv(rules_path)
    sponsors = load_sponsors()
    
    reports_generated = 0
    for sponsor in sponsors:
        print(f"Generating recommendations for {sponsor['name']}...")
        sponsor_rules = match_sponsor_to_rules(sponsor, rules_df)
        
        # Generate the report text
        report_data = generate_report(sponsor, sponsor_rules)
        
        # Save to file
        safe_name = sponsor["name"].replace(" ", "_").lower()
        filepath = f"output/reports/{safe_name}_report.json"
        
        with open(filepath, "w") as f:
            json.dump(report_data, f, indent=4)
            
        reports_generated += 1
        
    print(f"Successfully generated {reports_generated} sponsor reports in output/reports/")

if __name__ == "__main__":
    process_recommendations()
