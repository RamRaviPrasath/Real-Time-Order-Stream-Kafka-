REQUIRED_FIELDS = ["order_id", "customer_id", "product", "quantity", "amount", "event_time"]

def is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)

def is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)

def is_text(v):
    return isinstance(v, str) and v.strip() != ""

def data_validation(data):
    if not isinstance(data, dict):
        return False, "record is not a JSON object"

    missing = [f for f in REQUIRED_FIELDS if f not in data]
    if missing:
        return False, "Missing fields: " + ", ".join(missing)

    errors = []
    if not (is_int(data["order_id"]) and data["order_id"] > 0):
        errors.append("order_id")
    if not is_text(data["customer_id"]):
        errors.append("customer_id")
    if not is_text(data["product"]):
        errors.append("product")
    if not (is_int(data["quantity"]) and data["quantity"] > 0):
        errors.append("quantity")
    if not (is_number(data["amount"]) and data["amount"] > 0):
        errors.append("amount")
    if not is_text(data["event_time"]):
        errors.append("event_time")

    if errors:
        return False, "Invalid " + ", ".join(errors)
    return True, None