def data_validation(data):
    field_satify, error = check_required_field(data)
    if field_satify:
        errors = list()
        if data["order_id"] is None or data["order_id"] <= 0:
            errors.append("order_id")
        if  data["customer_id"] is None:
            errors.append("customer_id")
        if data["product"] is None:
            errors.append("product")
        if data["quantity"] is None or data["quantity"] <= 0:
            errors.append("quantity")
        if data["amount"] is None or data["amount"] <= 0:
            errors.append("amount")
        
        if len(errors) > 0:
            reason = "Invalid " + ", ".join(errors)
            return False, reason
        else:
            return True, None
    else:
        return field_satify, error

def check_required_field(data):
    fields = ["order_id", "customer_id", "product", "quantity", "amount", "event_time"]
    for f in fields:
        if f not in data:
            return False, f"{f} is missed in data"
    return True, None