#!/usr/bin/env python3
"""
Dataset Download Script
Downloads the Smart Logistics Supply Chain Dataset from Kaggle
and prepares it for the batch processing pipeline.
"""

import os
import shutil
import sys

def download_dataset():
    """Download the logistics dataset from Kaggle"""
    
    print("=" * 60)
    print("  Smart Logistics Supply Chain Dataset Downloader")
    print("=" * 60)
    
    try:
        import kagglehub
    except ImportError:
        print("\nInstalling kagglehub...")
        os.system(f"{sys.executable} -m pip install kagglehub")
        import kagglehub
    
    print("\nDownloading dataset from Kaggle...")
    print("Dataset: ziya07/smart-logistics-supply-chain-dataset")
    
    # Download the dataset
    path = kagglehub.dataset_download("ziya07/smart-logistics-supply-chain-dataset")
    
    print(f"\nDataset downloaded to: {path}")
    
    # Find CSV files in the downloaded path
    csv_files = []
    for root, dirs, files in os.walk(path):
        for file in files:
            if file.endswith('.csv'):
                csv_files.append(os.path.join(root, file))
    
    if csv_files:
        print(f"\nFound CSV files:")
        for csv_file in csv_files:
            print(f"  - {csv_file}")
        
        # Copy the first CSV file to the data directory
        data_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data")
        os.makedirs(data_dir, exist_ok=True)
        
        destination = os.path.join(data_dir, "logistics_data.csv")
        shutil.copy(csv_files[0], destination)
        print(f"\nDataset copied to: {destination}")
        
    else:
        print("\nWARNING: No CSV files found in the downloaded dataset")
    
    print("\n" + "=" * 60)
    print("  Download Complete!")
    print("=" * 60)
    
    return path

if __name__ == "__main__":
    download_dataset()
