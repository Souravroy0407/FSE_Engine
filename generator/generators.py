import time
import random
import uuid
import logging
from faker import Faker

logger = logging.getLogger(__name__)
fake = Faker()

class TransactionGenerator:
    """
    Generates realistic e-commerce transactions.
    Occasionally introduces 'fraudulent' behavior (anomalies) to provide
    meaningful signals to the downstream Machine Learning model.
    """
    def __init__(self):
        self.categories = ['electronics', 'clothing', 'home', 'beauty', 'sports']
        self.device_types = ['mobile', 'desktop', 'tablet']
        # Keeping track of generated users simulates repeat behaviors (useful for fraud paths)
        self.known_users = [str(uuid.uuid4()) for _ in range(150)]
        logger.info("TransactionGenerator initialized.")

    def generate(self) -> dict:
        is_fraud = random.random() < 0.05  # 5% chance of intentional anomaly

        # 80% chance it's a known user, 20% it's a completely new user
        user_id = random.choice(self.known_users) if random.random() > 0.2 else str(uuid.uuid4())

        if is_fraud:
            # Anomaly: Unusually high amount from a randomized rare location
            amount = round(random.uniform(2000.0, 10000.0), 2)
            location = fake.country() 
            logger.debug(f"[Simulated Fraud] User {user_id} generated an anomalous transaction of ${amount} in {location}.")
        else:
            # Normal user behavior: Modest amounts, mostly from US or localized areas
            amount = round(random.uniform(5.0, 500.0), 2)
            location = "United States"

        payload = {
            "transaction_id": str(uuid.uuid4()),
            "user_id": user_id,
            "amount": amount,
            "location": location,
            "device_type": random.choice(self.device_types),
            "merchant_category": random.choice(self.categories),
            "timestamp": int(time.time()),
            "is_fraud_injected": "true" if is_fraud else "false" # Explicit string for easy parsing
        }
        return payload

class ReviewGenerator:
    """
    Generates product reviews with implied sentiment.
    Later, we'll use a HuggingFace NLP model on PySpark to classify this text.
    """
    def __init__(self):
        self.products = [f"PROD-{i}" for i in range(1, 100)]
        # Sentiment-oriented vocabulary ensures the downstream model has clear positive/negative signals
        self.positive_keywords = ["love", "great", "excellent", "amazing", "perfect", "highly recommend"]
        self.negative_keywords = ["terrible", "bad", "broken", "awful", "worst", "hate", "waste of money"]
        self.neutral_keywords = ["okay", "average", "fine", "expected", "normal", "mediocre"]
        logger.info("ReviewGenerator initialized.")

    def generate(self) -> dict:
        # Bias the distribution slightly towards positive reviews
        sentiment_type = random.choices(['positive', 'negative', 'neutral'], weights=[0.6, 0.2, 0.2])[0]

        if sentiment_type == 'positive':
            review_text = f"I absolutely {random.choice(self.positive_keywords)} this item! {fake.sentence()}"
            rating = random.randint(4, 5)
        elif sentiment_type == 'negative':
            review_text = f"This is {random.choice(self.negative_keywords)}. {fake.sentence()}"
            rating = random.randint(1, 2)
        else:
            review_text = f"It's {random.choice(self.neutral_keywords)}. {fake.sentence()}"
            rating = 3

        payload = {
            "review_id": str(uuid.uuid4()),
            "user_id": str(uuid.uuid4()),
            "product_id": random.choice(self.products),
            "review_text": review_text,
            "rating": rating,
            "timestamp": int(time.time())
        }
        return payload
