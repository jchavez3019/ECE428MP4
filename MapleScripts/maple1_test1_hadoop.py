import sys

type_x = sys.argv[1]

for line in sys.stdin:
    interconnne_field = line.split(',')[10]
    if interconnne_field != type_x:
        continue

    detection_field = line.split(',')[9]

    if '/' in detection_field:
        detection_field = detection_field.replace('/', '_')

    print(detection_field, 1)