"""Independent pure-Python vendor reference evaluators for external verification."""

import re
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal
from fractions import Fraction


def eval_datastage_trim(value: str | None, collapse_tabs: bool = True) -> str | None:
    """Evaluates IBM InfoSphere DataStage single-argument Trim semantics.

    Args:
        value: Input string or None.
        collapse_tabs: Whether tabs are stripped and collapsed alongside spaces.
    """
    if value is None:
        return None

    if collapse_tabs:
        stripped = value.strip(" \t")
        return re.sub(r"[ \t]+", " ", stripped)

    stripped = value.strip(" ")
    return re.sub(r" +", " ", stripped)


def eval_m_equals(left: object, right: object) -> bool:
    """Evaluates Microsoft Power Query M null-safe equality without 3VL propagation.

    Args:
        left: Left operand value or None.
        right: Right operand value or None.
    """
    if left is None and right is None:
        return True

    if left is None or right is None:
        return False

    if isinstance(left, bool) != isinstance(right, bool):
        return False

    return left == right


def eval_m_round(
    value: float | Decimal | None,
    digits: int = 0,
    mode: str = "to_even",
) -> Decimal | None:
    """Evaluates Microsoft Power Query M Number.Round with ties-to-even default.

    Args:
        value: Numeric value or None.
        digits: Decimal places to round toward.
        mode: Rounding mode, either 'to_even' or 'away_from_zero'.
    """
    if value is None:
        return None

    decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
    quantizer = Decimal(1) if digits == 0 else Decimal(10) ** (-digits)
    rounding_rule = ROUND_HALF_EVEN if mode == "to_even" else ROUND_HALF_UP
    return decimal_value.quantize(quantizer, rounding=rounding_rule)


def eval_datastage_edge_trim(
    value: str | None, side: str, trim_tabs: bool = True
) -> str | None:
    """Evaluates IBM DataStage TrimF and TrimB edge trimming.

    Args:
        value: Input string or None.
        side: Trimmed edge, either 'leading' or 'trailing'.
        trim_tabs: Whether tabs are stripped alongside spaces.
    """
    if value is None:
        return None

    characters = " \t" if trim_tabs else " "
    return value.lstrip(characters) if side == "leading" else value.rstrip(characters)


def eval_datastage_character_trim(
    value: str | None, trim_character: str, option: str = "R"
) -> str | None:
    """Evaluates DataStage Trim with an explicit character and option letter.

    Args:
        value: Input string or None.
        trim_character: Single character to strip.
        option: One of A, B, D, E, F, L, R, or T, where D, E, and F ignore the character.
    """
    if value is None:
        return None

    if option == "D":
        return eval_datastage_trim(value)
    if option == "E":
        return eval_datastage_edge_trim(value, "trailing")
    if option == "F":
        return eval_datastage_edge_trim(value, "leading")

    if option == "L":
        return value.lstrip(trim_character)
    if option == "T":
        return value.rstrip(trim_character)
    if option == "B":
        return value.strip(trim_character)
    if option == "A":
        return "".join(character for character in value if character != trim_character)

    kept: list[str] = []
    for character in value.strip(trim_character):
        if character == trim_character and kept and kept[-1] == trim_character:
            continue
        kept.append(character)

    return "".join(kept)


def eval_datastage_substring(
    value: str | None, start: int | None, length: int | None
) -> str | None:
    """Evaluates the DataStage [start, length] operator with a one-based start.

    Args:
        value: Input string or None.
        start: One-based start position, where values below one mean one.
        length: Character count, where values below one yield an empty string.
    """
    if value is None or start is None or length is None:
        return None

    offset = max(start, 1) - 1
    return value[offset : offset + max(length, 0)]


def eval_datastage_field(
    value: str | None, delimiter: str, occurrence: int | None
) -> str | None:
    """Evaluates DataStage Field for a single delimited group.

    Args:
        value: Input string or None.
        delimiter: Single delimiter character.
        occurrence: One-based field position, where values below one mean one.
    """
    if value is None or occurrence is None:
        return None

    fields = value.split(delimiter)
    position = max(occurrence, 1)
    return fields[position - 1] if position <= len(fields) else ""


def eval_datastage_truthy(value: float | None) -> bool:
    """Evaluates a numeric DataStage If condition, where null takes the Else branch.

    Args:
        value: Numeric condition value or None.
    """
    return value is not None and value != 0


def eval_datastage_convert(
    from_characters: str | None,
    to_characters: str | None,
    expression: str | None,
) -> str | None:
    """Evaluates IBM DataStage Convert(from_chars, to_chars, expression) character mapping.

    Args:
        from_characters: Source characters to map or remove.
        to_characters: Replacement characters matched positionally against from_characters.
        expression: Target string to transform.
    """
    if from_characters is None or to_characters is None or expression is None:
        return None

    mapping: dict[str, str] = {}
    for index, source_char in enumerate(from_characters):
        if source_char in mapping:
            continue
        mapping[source_char] = (
            to_characters[index] if index < len(to_characters) else ""
        )

    return "".join(mapping.get(character, character) for character in expression)


def eval_m_text_trim(value: str | None, side: str = "both") -> str | None:
    """Evaluates Power Query M Text.Trim, Text.TrimStart, and Text.TrimEnd whitespace removal.

    Args:
        value: Input text or None.
        side: Trimmed edge, one of 'both', 'leading', or 'trailing'.
    """
    if value is None:
        return None

    whitespace = " \t\r\n"
    if side == "leading":
        return value.lstrip(whitespace)
    if side == "trailing":
        return value.rstrip(whitespace)
    return value.strip(whitespace)


def eval_m_before_delimiter(text: str | None, delimiter: str | None) -> str | None:
    """Evaluates 2-argument Power Query M Text.BeforeDelimiter(text, delimiter).

    Args:
        text: Input string or None.
        delimiter: Delimiter substring or None.
    """
    if text is None or delimiter is None:
        return None
    if delimiter == "":
        return ""
    position = text.find(delimiter)
    return text if position < 0 else text[:position]


def eval_m_after_delimiter(text: str | None, delimiter: str | None) -> str | None:
    """Evaluates 2-argument Power Query M Text.AfterDelimiter(text, delimiter).

    Args:
        text: Input string or None.
        delimiter: Delimiter substring or None.
    """
    if text is None or delimiter is None:
        return None
    if delimiter == "":
        return text
    position = text.find(delimiter)
    return "" if position < 0 else text[position + len(delimiter) :]


def eval_m_text_repeat(text: str | None, count: int | None) -> str | None:
    """Evaluates Power Query M Text.Repeat(text, count) for non-negative integer counts.

    Args:
        text: Input string or None.
        count: Non-negative repetition count or None.
    """
    if text is None or count is None:
        return None
    if count < 0:
        raise ValueError("Power Query M Text.Repeat count must be non-negative")
    return text * count


def round_fraction_half_away(value: Fraction, scale: int) -> Decimal:
    """Rounds an exact fraction half away from zero to a fixed count of fractional digits.

    Args:
        value: Exact rational value.
        scale: Count of fractional decimal digits to keep.
    """
    scaled = abs(value) * 10**scale
    magnitude = Decimal((2 * scaled.numerator + scaled.denominator) // (2 * scaled.denominator))
    rounded = magnitude.scaleb(-scale)
    return -rounded if value < 0 else rounded


def _base_10000_weight(value: Decimal) -> tuple[int, int]:
    """Returns the weight and value of the leading PostgreSQL NUMERIC base-10000 digit.

    Args:
        value: Decimal value to inspect.
    """
    if value == 0:
        return 0, 0

    magnitude = abs(value)
    weight = magnitude.adjusted() // 4
    return weight, int(magnitude.scaleb(-4 * weight))


def eval_postgres_numeric_division(numerator: Decimal, denominator: Decimal) -> Decimal:
    """Evaluates PostgreSQL NUMERIC division with the select_div_scale result scale.

    Args:
        numerator: Dividend whose exponent carries its display scale.
        denominator: Nonzero divisor whose exponent carries its display scale.
    """
    numerator_weight, numerator_lead = _base_10000_weight(numerator)
    denominator_weight, denominator_lead = _base_10000_weight(denominator)
    quotient_weight = numerator_weight - denominator_weight - (numerator_lead <= denominator_lead)
    scale = max(
        16 - 4 * quotient_weight,
        -numerator.as_tuple().exponent,
        -denominator.as_tuple().exponent,
        0,
    )
    return round_fraction_half_away(Fraction(numerator) / Fraction(denominator), scale)
