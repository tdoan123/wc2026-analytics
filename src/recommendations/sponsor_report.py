from datetime import datetime

def generate_report(sponsor, rules_df):
    report = {
        "sponsor": sponsor["name"],
        "category": sponsor["category"],
        "generated_at": datetime.now().isoformat(),
        "primary_recommendation": None,
        "secondary_recommendations": [],
        "venues_to_avoid": [],
        "supporting_rules": []
    }
    
    if rules_df.empty:
        report["primary_recommendation"] = "Not enough data matched your exact target segments yet."
        return report
        
    # Get top 3 rules
    top_rules = rules_df.head(3).to_dict(orient="records")
    
    if len(top_rules) > 0:
        best_rule = top_rules[0]
        ant = best_rule['antecedents']
        con = best_rule['consequents']
        conf = round(best_rule['confidence'] * 100, 1)
        
        report["primary_recommendation"] = f"Activate where [{ant}] occurs."
        report["supporting_rules"].append({
            "insight": f"When fans exhibit [{ant}], they are {conf}% likely to also exhibit [{con}].",
            "lift": round(best_rule['lift'], 2)
        })
        
    for i in range(1, len(top_rules)):
        rule = top_rules[i]
        report["secondary_recommendations"].append(
            f"Fans mapped to [{rule['antecedents']}] have high affinity for [{rule['consequents']}]."
        )
        report["supporting_rules"].append({
            "insight": f"Confidence: {round(rule['confidence']*100, 1)}%",
            "lift": round(rule['lift'], 2)
        })
        
    # Build list of venues to avoid (those completely missing from the top 10 rules matching the sponsor)
    all_venues = ["BC_Place", "PNE_Fan_Festival", "Shipyards_Soccer_House", "Granville_Street", "Surrey_Fan_Zone", "Science_World"]
    seen_venues = []
    
    top_10 = rules_df.head(10)
    for _, r in top_10.iterrows():
        text = str(r['antecedents']) + " " + str(r['consequents'])
        for v in all_venues:
            if v in text and v not in seen_venues:
                seen_venues.append(v)
                
    avoid = [v for v in all_venues if v not in seen_venues]
    if avoid:
        report["venues_to_avoid"] = avoid
        
    return report
