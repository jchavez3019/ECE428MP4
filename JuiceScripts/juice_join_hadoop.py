import sys

# juice worker for join will combine all lines within different files to the output file

field_dict1 = {}
field_dict2 = {}

# read and deal with each line
for line in sys.stdin:
    line = line.strip()
    field_key, data_type, temp_line = line.split(' ', 2)
    if data_type == '0':
        if field_key not in field_dict1:
            field_dict1[field_key] = []
        field_dict1[field_key].append(temp_line)
    else:
        if field_key not in field_dict2:
            field_dict2[field_key] = []
        field_dict2[field_key].append(temp_line)

print('dict1 num: '+str(len(field_dict1.keys())))
print('dict2 num: '+str(len(field_dict2.keys())))

same_count = 0
# output each combination
for k1 in field_dict1.keys():
    if k1 in field_dict2.keys():
        same_count += 1
        print('length field_dict1.value(): '+str(len(field_dict1[k1])))
        print('length field_dict2.value(): '+str(len(field_dict2[k1])))
        for v1 in field_dict1[k1]:
            for v2 in field_dict2[k1]:
                print('current count: '+str(same_count)+v1+','+v2)

print('same key count num: '+str(same_count))