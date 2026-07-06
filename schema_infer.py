import json

def infer_schema(data, max_depth=3, current_depth=0):
    """
    Recursively infers a schema-like structure from JSON data.
    Returns a dict representing the structure with types.
    """
    if current_depth > max_depth:
        return "..."  # Prevent infinite recursion

    if isinstance(data, dict):
        schema = {}
        for key, value in data.items():
            schema[key] = infer_schema(value, max_depth, current_depth + 1)
        return schema
    elif isinstance(data, list):
        if data:
            # Assume all items have same structure
            return [infer_schema(data[0], max_depth, current_depth + 1)]
        else:
            return []
    else:
        return type(data).__name__

# Example usage with json_data
# schema = infer_schema(json_data)
# print(json.dumps(schema, indent=2))