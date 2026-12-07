#!/usr/bin/env python3
"""
Export Batch Processing Results from HDFS to CSV files
"""

import subprocess
import json
import csv
import os

def export_to_csv(hdfs_path, output_file, columns):
    """Export HDFS data to CSV file"""
    print(f"Exporting {hdfs_path}...")
    
    # Get data from HDFS using text format
    cmd = f'docker exec namenode hdfs dfs -text {hdfs_path}'
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode != 0:
        print(f"Error reading {hdfs_path}: {result.stderr}")
        return
    
    # Parse the output
    lines = result.stdout.strip().split('\n')
    data = []
    for line in lines:
        if line.strip():
            try:
                # Try to parse as comma-separated values
                values = line.split(',')
                if len(values) == len(columns):
                    data.append(values)
            except:
                pass
    
    # Write to CSV
    with open(output_file, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(data)
    
    print(f"✅ Exported {len(data)} rows to {output_file}")

def main():
    results_dir = "results"
    os.makedirs(results_dir, exist_ok=True)
    
    print("\n" + "="*70)
    print("EXPORTING BATCH PROCESSING RESULTS")
    print("="*70 + "\n")
    
    # Export Asset Utilization Scores
    export_to_csv(
        "/output/batch_results/asset_utilization_scores/part-*",
        f"{results_dir}/asset_utilization_scores.csv",
        ["Asset_ID", "Avg_Asset_Utilization", "Total_Logistics_Delay", "Total_Records"]
    )
    
    # Export Top Delay Reasons
    export_to_csv(
        "/output/batch_results/top_delay_reasons/part-*",
        f"{results_dir}/top_delay_reasons.csv",
        ["Logistics_Delay_Reason", "Count", "Avg_Logistics_Delay"]
    )
    
    # Export Route Performance Ranking
    export_to_csv(
        "/output/batch_results/route_performance_ranking/part-*",
        f"{results_dir}/route_performance_ranking.csv",
        ["Region_Lat", "Region_Lon", "Avg_Waiting_Time", "Rank", "Percent_Rank"]
    )
    
    print("\n" + "="*70)
    print("✅ ALL BATCH RESULTS EXPORTED SUCCESSFULLY")
    print("="*70 + "\n")

if __name__ == "__main__":
    main()
