import sys

# read from the two input files and deal with 'join' function
# read file1 is from distributed_filecache
# read file2 is from stdin
# sample data_field_info: [(0, "field1, field2,,,"), (1, "field1, field2,,,")]
# sample additional_arguments: field1(from data1) = field2(from data2)
# for each data it reads, it will generate key-value pair:(field1/field2, whole line)
field1 = sys.argv[1]
field2 = sys.argv[3]

file1 = open('a.csv', 'r')

# we assume that both two files are same, other that we need to pass the schema of file2 as arguments
schema = file1.readline()

field1_index = schema.split(',').index(field1)
field2_index = schema.split(',').index(field2)

for line in file1:
    temp_field = line.split(',')[field1_index]
    if temp_field == "":
        continue

    print(temp_field, line.strip())


for line in sys.stdin:
    temp_field = line.split(',')[field2_index]
    if temp_field == "":
        continue

    print(temp_field, line.strip())




