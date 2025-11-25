import sys

word_dict = {}

for line in sys.stdin:
    line = line.strip()

    field_key, _ = line.split(' ', 1)

    if field_key not in word_dict:
        word_dict[field_key] = 0

    word_dict[field_key] += 1

for k, v in word_dict.items():
    print(k, v)
