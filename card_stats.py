"""Parse counters from listing cards, including abbreviated WordPress counts."""
import re
from decimal import Decimal


def parse_count(value):
    text = ''.join(str(value).upper().split())
    match = re.fullmatch(r'(\d+(?:[.,]\d+)?)([KM])', text)
    if match:
        return int(Decimal(match[1].replace(',', '.')) * (1000 if match[2] == 'K' else 1000000))
    if re.fullmatch(r'\d+|\d{1,3}(?:[.,]\d{3})+', text):
        return int(text.replace(',', '').replace('.', ''))
    return 0


def card_stats(item):
    stats = {}
    for key, selector in [('likes', '.dp-post-likes'), ('views', '.views'),
                          ('comments', '.comments'), ('shares', '.shares')]:
        node = item.select_one(f'{selector} i.count')
        if node is not None:
            stats[key] = parse_count(node.get_text(strip=True))
    return stats
