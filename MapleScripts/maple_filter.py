# import subprocess
import re


def maple_executable(num_partitions, output_file_prefix, temp_directory, additional_arguments = None):
    # read from the input file and patch the pattern for each line 
    # sample additional_arguments: REGEXP
    key_files = []

    input_path_filename = '/home/jorgejc2/MPs/ece428mp4/partitions/partition_0.csv'

    read_f = open(input_path_filename, "r")
    output_filename = output_file_prefix + '_1' + '.txt'
    key_files.append(output_filename)
    output_filepath = temp_directory + output_filename

    output_file = open(output_filepath, 'w')

    file_lines = read_f.readlines()
    for line in file_lines:
        if re.search(additional_arguments[0], line):
            output_file.write(line)

    read_f.close()
    output_file.close()

    return key_files


if __name__ == "__main__":
    maple_executable("../files/TrafficSignalIntersections.csv", "example_prefix", "Video,Radio")


    # find the field's column num s
    # first_line = read_f.readline().strip('\n')
    # fields = []
    # patterns = []

    # isField = True
    # for word in additional_arguments:
    #     if word.lower() == 'AND':
    #         isField = True
    #         continue
    #     if isField:
    #         fields.append

    # awk '$3 ~ /M/ && $4 ~ /22/' test_awk.txt

    # for word in first_line.split():
    #     pass
    # filter all lines' target field match the REGEXP