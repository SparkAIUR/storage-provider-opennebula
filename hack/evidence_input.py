import json
import math


class EvidenceError(ValueError):
    pass


def require(ok, message):
    if not ok:
        raise EvidenceError(message)


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def strict_json_loads(data):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate JSON member")
            result[key] = value
        return result

    def invalid_constant(_):
        raise EvidenceError("non-finite JSON number")

    def finite_float(token):
        value = float(token)
        require(math.isfinite(value), "non-finite JSON number")
        return value

    return json.loads(
        data,
        object_pairs_hook=unique_object,
        parse_constant=invalid_constant,
        parse_float=finite_float,
    )
