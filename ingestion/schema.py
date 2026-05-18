def get_expected_schema(table_name: str):
    """Returns expected columns for schema validation"""
    schemas = {
        "customers": ["customer_id", "name", "region", "signup_date", 
                     "is_current", "effective_from", "effective_to"],
        "products": ["product_id", "product_name", "category", "price"],
        "transactions": ["transaction_id", "customer_id", "product_id", 
                        "amount", "transaction_date", "status", "channel"]
    }
    return schemas.get(table_name, [])