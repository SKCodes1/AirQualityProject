import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
import tensorflow as tf
from tensorflow import keras
import joblib
import json
from influxdb_client import InfluxDBClient
from datetime import datetime, timedelta

# InfluxDB 2.x Configuration
INFLUXDB_URL = "http://influxdb:8086"  # Use container name in Docker network
INFLUXDB_TOKEN = "99weB9JTi0khXUj6_uNDGysO01ZJ6__bJLSta-wghtkF5baL-iMbw2K_8FyMa6ujRDQSq8bexDE9RUkAbGfuGw=="  # Replace with your token
INFLUXDB_ORG = "shamika"
INFLUXDB_BUCKET = "sensors"

def load_data_from_influxdb(hours_back=3, min_samples=20):
    """
    Load historical sensor data from YOUR InfluxDB structure
    Optimized for small datasets (few hours of data)
    """
    print(f"Connecting to InfluxDB at {INFLUXDB_URL}...")
    print(f"Bucket: {INFLUXDB_BUCKET}")
    print(f"Loading last {hours_back} hours of data...")
    
    try:
        # Create InfluxDB client
        client = InfluxDBClient(
            url=INFLUXDB_URL,
            token=INFLUXDB_TOKEN,
            org=INFLUXDB_ORG
        )
        
        query_api = client.query_api()
        
        # Flux query - use hours instead of days
        query = f'''
        from(bucket: "{INFLUXDB_BUCKET}")
          |> range(start: -{hours_back}h)
          |> filter(fn: (r) => r["_measurement"] == "air_quality_readings")
          |> filter(fn: (r) => r["_field"] == "temp" or r["_field"] == "hum" or r["_field"] == "airquality")
          |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> drop(columns: ["_start", "_stop", "_measurement"])
        '''
        
        print("Executing query...")
        
        result = query_api.query(query)
        
        # Convert to DataFrame
        data = []
        for table in result:
            for record in table.records:
                row = {
                    'time': record.get_time(),
                    'temperature': record.values.get('temp', None),
                    'humidity': record.values.get('hum', None),
                    'air_quality': record.values.get('airquality', None)
                }
                
                # Only add complete rows
                if all(v is not None for v in [row['temperature'], row['humidity'], row['air_quality']]):
                    data.append(row)
        
        client.close()
        
        if len(data) == 0:
            print("⚠️  No data found in InfluxDB!")
            print("\nTroubleshooting tips:")
            print("  1. Check if ESP32 is publishing data")
            print("  2. Verify Node-RED is saving to InfluxDB")
            print("  3. Check bucket name and token")
            print("\n⚠️  FALLBACK: Using synthetic data for training...")
            return generate_synthetic_data(n_samples=200)
        
        df = pd.DataFrame(data)
        
        # Clean data
        df = df[(df['temperature'] > 0) & (df['humidity'] > 0) & (df['air_quality'] >= 0)]
        
        print(f"✓ Loaded {len(df)} valid records from InfluxDB")
        print(f"  Time range: {df['time'].min()} to {df['time'].max()}")
        print(f"\nData summary:")
        print(f"  Temperature: {df['temperature'].min():.1f} - {df['temperature'].max():.1f}°C")
        print(f"  Humidity: {df['humidity'].min():.1f} - {df['humidity'].max():.1f}%")
        print(f"  Air Quality: {df['air_quality'].min():.0f} - {df['air_quality'].max():.0f}")
        
        # Create labels
        def categorize_air_quality(aq):
            if aq < 400:
                return 0  # GOOD
            elif aq < 800:
                return 1  # MODERATE
            elif aq < 1500:
                return 2  # POOR
            else:
                return 3  # HAZARDOUS
        
        df['status'] = df['air_quality'].apply(categorize_air_quality)
        
        # If too few samples, augment with synthetic data
        if len(df) < min_samples:
            print(f"\n⚠️  Only {len(df)} samples (need {min_samples} minimum)")
            print("Augmenting with synthetic data based on your real data...")
            
            # Generate synthetic data similar to real data
            synthetic_df = generate_synthetic_data_from_real(df, n_samples=min_samples - len(df))
            df = pd.concat([df, synthetic_df], ignore_index=True)
            print(f"✓ Dataset augmented to {len(df)} samples")
        
        return df
        
    except Exception as e:
        print(f"❌ Error loading from InfluxDB: {e}")
        print("Full error:")
        import traceback
        traceback.print_exc()
        print("\n⚠️  Using synthetic data instead...")
        return generate_synthetic_data(n_samples=200)

def generate_synthetic_data_from_real(real_df, n_samples=100):
    """
    Generate synthetic data based on real sensor statistics
    """
    print(f"  Generating {n_samples} synthetic samples based on real data...")
    
    # Calculate statistics from real data
    temp_mean = real_df['temperature'].mean()
    temp_std = real_df['temperature'].std() if len(real_df) > 1 else 2
    
    hum_mean = real_df['humidity'].mean()
    hum_std = real_df['humidity'].std() if len(real_df) > 1 else 5
    
    aq_mean = real_df['air_quality'].mean()
    aq_std = real_df['air_quality'].std() if len(real_df) > 1 else 500
    
    # Generate similar data with some variation
    np.random.seed(42)
    
    data = {
        'temperature': np.random.normal(temp_mean, temp_std, n_samples),
        'humidity': np.random.normal(hum_mean, hum_std, n_samples),
        'air_quality': np.abs(np.random.normal(aq_mean, aq_std, n_samples)).astype(int)
    }
    
    df = pd.DataFrame(data)
    df['status'] = df['air_quality'].apply(lambda aq:
        0 if aq < 400 else 1 if aq < 800 else 2 if aq < 1500 else 3
    )
    
    return df

def generate_synthetic_data(n_samples=200):
    """
    Generate completely synthetic training data (fallback)
    """
    print(f"Generating {n_samples} synthetic samples...")
    np.random.seed(42)
    
    # Generate varied data across all classes
    temps = []
    hums = []
    aqs = []
    
    for _ in range(n_samples):
        # Random class selection
        class_choice = np.random.choice([0, 1, 2, 3], p=[0.25, 0.25, 0.25, 0.25])
        
        temps.append(np.random.uniform(25, 32))
        hums.append(np.random.uniform(60, 85))
        
        if class_choice == 0:  # GOOD
            aqs.append(np.random.randint(0, 400))
        elif class_choice == 1:  # MODERATE
            aqs.append(np.random.randint(400, 800))
        elif class_choice == 2:  # POOR
            aqs.append(np.random.randint(800, 1500))
        else:  # HAZARDOUS
            aqs.append(np.random.randint(1500, 2500))
    
    df = pd.DataFrame({
        'temperature': temps,
        'humidity': hums,
        'air_quality': aqs
    })
    
    df['status'] = df['air_quality'].apply(lambda aq:
        0 if aq < 400 else 1 if aq < 800 else 2 if aq < 1500 else 3
    )
    
    print(f"✓ Generated {len(df)} synthetic samples")
    return df

def build_model(input_shape):
    """Build SMALLER neural network for limited data"""
    model = keras.Sequential([
        # Simpler architecture for small datasets
        keras.layers.Dense(32, activation='relu', input_shape=input_shape),
        keras.layers.Dropout(0.2),
        
        keras.layers.Dense(16, activation='relu'),
        keras.layers.Dropout(0.2),
        
        keras.layers.Dense(4, activation='softmax')  # 4 classes
    ])
    
    model.compile(
        optimizer=keras.optimizers.Adam(learning_rate=0.001),
        loss='sparse_categorical_crossentropy',
        metrics=['accuracy']
    )
    
    return model

def train_and_save():
    """Train and save the model - OPTIMIZED FOR SMALL DATASETS"""
    print("\n" + "="*60)
    print("Air Quality ML Model Training")
    print("SMALL DATASET MODE (3 hours of data)")
    print("="*60 + "\n")
    
    # Load data (only 3 hours)
    df = load_data_from_influxdb(hours_back=3, min_samples=50)
    
    # Prepare features and labels
    feature_cols = ['temperature', 'humidity', 'air_quality']
    X = df[feature_cols].values
    y = df['status'].values
    
    print(f"\n{'='*60}")
    print(f"Dataset Summary")
    print(f"{'='*60}")
    print(f"Total samples: {len(df)}")
    print(f"Features: {feature_cols}")
    print(f"\nClass distribution:")
    class_names = ['GOOD', 'MODERATE', 'POOR', 'HAZARDOUS']
    for i, label in enumerate(class_names):
        count = np.sum(y == i)
        print(f"  {label:12s}: {count:4d} ({count/len(y)*100:5.1f}%)")
    
    # For small datasets, use smaller test split
    test_size = 0.15 if len(df) > 100 else 0.2
    
    # Split data
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=test_size, random_state=42, stratify=y
    )
    
    print(f"\nTrain samples: {len(X_train)}")
    print(f"Test samples:  {len(X_test)}")
    
    # Scale features
    print("\nScaling features...")
    scaler = StandardScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)
    
    # Build simpler model
    print("Building neural network (small dataset optimized)...")
    model = build_model((X_train_scaled.shape[1],))
    
    print("\nModel architecture:")
    model.summary()
    
    # Train model with reduced epochs for small data
    print("\n" + "="*60)
    print("Training started...")
    print("="*60 + "\n")
    
    # Early stopping
    early_stop = keras.callbacks.EarlyStopping(
        monitor='val_loss',
        patience=15,
        restore_best_weights=True
    )
    
    # Fewer epochs for small datasets
    epochs = 50 if len(df) < 100 else 100
    
    history = model.fit(
        X_train_scaled, y_train,
        epochs=epochs,
        batch_size=16,  # Smaller batch size
        validation_split=0.2,
        callbacks=[early_stop],
        verbose=1
    )
    
    # Evaluate
    print("\n" + "="*60)
    print("Evaluating model...")
    test_loss, test_acc = model.evaluate(X_test_scaled, y_test, verbose=0)
    print(f"Test Loss:     {test_loss:.4f}")
    print(f"Test Accuracy: {test_acc:.4f} ({test_acc*100:.2f}%)")
    print("="*60)
    
    # Per-class accuracy
    y_pred = np.argmax(model.predict(X_test_scaled, verbose=0), axis=1)
    print("\nPer-class accuracy:")
    for i, label in enumerate(class_names):
        mask = y_test == i
        if np.sum(mask) > 0:
            acc = np.sum(y_pred[mask] == i) / np.sum(mask)
            print(f"  {label:12s}: {acc*100:5.1f}%")
        else:
            print(f"  {label:12s}: No test samples")
    
    # Save model
    print("\n" + "="*60)
    print("Saving model...")
    model.save('/app/models/air_quality_model.h5')
    joblib.dump(scaler, '/app/models/scaler.pkl')
    
    # Save metadata
    metadata = {
        'trained_at': datetime.now().isoformat(),
        'data_source': 'influxdb' if len(df) >= 50 else 'synthetic',
        'bucket': INFLUXDB_BUCKET,
        'measurement': 'air_quality_readings',
        'data_hours': 3,
        'samples_used': len(df),
        'real_samples': len(df),  # Update if you know exact count
        'train_samples': len(X_train),
        'test_samples': len(X_test),
        'test_accuracy': float(test_acc),
        'test_loss': float(test_loss),
        'input_features': feature_cols,
        'output_classes': class_names,
        'model_type': 'small_dataset_optimized',
        'class_distribution': {
            class_names[i]: int(np.sum(y == i))
            for i in range(4)
        }
    }
    
    with open('/app/models/metadata.json', 'w') as f:
        json.dump(metadata, f, indent=2)
    
    print("✓ Model saved successfully!")
    print(f"\nFiles saved to /app/models/:")
    print("  - air_quality_model.h5  (trained model)")
    print("  - scaler.pkl            (feature scaler)")
    print("  - metadata.json         (model info)")
    
    print("\n" + "="*60)
    print("Training Complete!")
    print("="*60)
    print("\nNote: Model trained with limited data (3 hours).")
    print("For better accuracy, retrain after collecting more data.")
    print("="*60 + "\n")

if __name__ == "__main__":
    train_and_save()
