from autogluon.tabular import TabularPredictor
import pandas as pd
import numpy as np

class TradingModelPredictor:
    def __init__(self, model_path):
        """
        Load AutoGluon model
        
        Args:
            model_path: Path to AutoGluon model directory (contains predictor.pkl)
        """
        print(f"📦 Loading model from {model_path}...")
        self.predictor = TabularPredictor.load(model_path)
        print(f"✅ Model loaded successfully")
        
        # Store feature columns expected by model
        self.feature_cols = self.predictor.feature_metadata_in.get_features()
        print(f"🔧 Model expects {len(self.feature_cols)} features")
    
    def predict_signal(self, features_df, threshold=None):
        """
        Generate trading signal from features
        
        Args:
            features_df: DataFrame with latest candle features
            threshold: Regression threshold for buy signal (optional)
        
        Returns:
            dict: {"action": "BUY"/"HOLD", "confidence": float, "predicted_return": float}
        """
        # Select only features model expects
        model_input = features_df[self.feature_cols].copy()
        
        # Get prediction (future return)
        predicted_return = self.predictor.predict(model_input).values[0]
        
        # Determine action based on threshold
        if threshold is None:
            # Use a default threshold (you can tune this)
            threshold = 0.002  # 0.2% expected return
        
        action = "BUY" if predicted_return >= threshold else "HOLD"
        confidence = abs(predicted_return)
        
        return {
            "action": action,
            "confidence": float(confidence),
            "predicted_return": float(predicted_return),
            "threshold": float(threshold)
        }