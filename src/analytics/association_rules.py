import os
import yaml
import pandas as pd
import numpy as np
from pyspark.sql import SparkSession
from mlxtend.preprocessing import TransactionEncoder
from mlxtend.frequent_patterns import apriori, association_rules

def load_config():
    with open("config/pipeline_config.yaml", "r") as f:
        return yaml.safe_load(f)

def process_analytics():
    spark = SparkSession.builder.appName("WC2026_Analytics").getOrCreate()
    os.makedirs("output/analytics", exist_ok=True)
    
    config = load_config()
    apriori_conf = config.get("apriori", {})
    min_support = apriori_conf.get("min_support", 0.05)
    min_confidence = apriori_conf.get("min_confidence", 0.6)
    min_lift = apriori_conf.get("min_lift", 1.2)
    max_rules = apriori_conf.get("max_rules", 50)

    print("Loading Silver Data...")
    journeys_df = spark.read.parquet("output/silver/fan_journeys").toPandas()
    tickets_df = spark.read.parquet("output/silver/enriched_tickets").toPandas()
    
    # We will build "shopping baskets" of items for what each fan did during a match day journey.
    baskets = []
    
    # For quick lookup, parse ticket data keyed by fan_id to get demographics
    fan_profiles = tickets_df[['fan_id', 'nationality', 'age_group', 'fan_travel_type']].drop_duplicates(subset=['fan_id'])
    fan_prof_dict = fan_profiles.set_index('fan_id').to_dict('index')
    
    # parse ticket purchase data keyed by (fan_id, match_date) to get match details. Drop duplicates if a fan bought multiple tickets for same match
    ticket_lookup = tickets_df.drop_duplicates(subset=['fan_id', 'match_date']).set_index(['fan_id', 'match_date'])[['seat_category', 'home_team', 'away_team', 'match_importance']].to_dict('index')

    for _, row in journeys_df.iterrows():
        basket = []
        fan_id = row['fan_id']
        j_date = row['date']
        
        # Demographics
        if fan_id in fan_prof_dict:
            prof = fan_prof_dict[fan_id]
            basket.append(f"Nat_{prof['nationality']}")
            basket.append(f"Age_{prof['age_group']}")
            basket.append(f"Travel_{prof['fan_travel_type']}")
            
        # Match Check
        ticket_key = (fan_id, j_date)
        if ticket_key in ticket_lookup:
            t = ticket_lookup[ticket_key]
            basket.append(f"Ticket_{t['seat_category']}")
            basket.append(f"Match_{t['home_team']}_vs_{t['away_team']}")
            basket.append(f"Stage_{t['match_importance']}")
        
        # Venues
        if isinstance(row.get('venues_visited'), (list, np.ndarray)):
            for v in row['venues_visited']:
                basket.append(f"Venue_{v}")
                
        # Transit Modes
        if isinstance(row.get('transit_modes'), (list, np.ndarray)):
            for tm in row['transit_modes']:
                basket.append(f"Transit_{tm}")
                
        # Activities
        if isinstance(row.get('activities_list'), (list, np.ndarray)):
            for acts in row['activities_list']:
                # activities_list might contain comma-separated strings inside the list
                if isinstance(acts, str):
                    for a in acts.split(','):
                        basket.append(f"Activity_{a.strip()}")
        
        # Optional: merchant categories wasn't explicitly saved inside journeys in the silver layer,
        # but the activities capture similar concepts (e.g. Activity_eat = Restaurant, Activity_drink = Bar)
        
        # Deduplicate the basket items
        baskets.append(list(set(basket)))

    print(f"Prepared {len(baskets)} transaction baskets. Running mlxtend Apriori...")
    
    # 1. One-Hot Encoding the baskets
    te = TransactionEncoder()
    te_ary = te.fit(baskets).transform(baskets)
    df_encoded = pd.DataFrame(te_ary, columns=te.columns_)

    # 2. Extract Frequent Itemsets
    # apriori() calculates the itemsets that show up together at least `min_support` % of the time
    frequent_itemsets = apriori(df_encoded, min_support=min_support, use_colnames=True)
    
    if frequent_itemsets.empty:
        print("No frequent itemsets found. Consider lowering the min_support threshold in pipeline_config.yaml.")
        spark.stop()
        return

    # 3. Build Association Rules
    rules = association_rules(frequent_itemsets, metric="confidence", min_threshold=min_confidence)
    
    if not rules.empty:
        # Filter strictly for valid lift 
        rules = rules[rules['lift'] >= min_lift]
        
        # Score the rule = Actionability (confidence * lift)
        rules['actionable_score'] = rules['confidence'] * rules['lift']
        rules = rules.sort_values(by='actionable_score', ascending=False)
        
        # Keep Top Max Rules
        rules = rules.head(max_rules)
        
        # Format for output (frozensets aren't great in CSVs)
        rules['antecedents'] = rules['antecedents'].apply(lambda x: ', '.join(list(x)))
        rules['consequents'] = rules['consequents'].apply(lambda x: ', '.join(list(x)))
        
        output_csv = "output/analytics/association_rules.csv"
        rules.to_csv(output_csv, index=False)
        print(f"Successfully wrote {len(rules)} association rules to {output_csv}")
    else:
        print("No association rules met the confidence/lift criteria.")
        
    spark.stop()

if __name__ == "__main__":
    process_analytics()
