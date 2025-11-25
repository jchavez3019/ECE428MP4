import sys

total_sum = 0

word_dict = {}

for line in sys.stdin:
    line.strip()

    _, word, count = line.split(' ', 2)

    if word not in word_dict:
        word_dict[word] = 0

    word_dict[word] += int(count)
    total_sum += int(count)

for word, count in word_dict.items():
    print(word, str(100*float(count)/float(total_sum))+'%')
