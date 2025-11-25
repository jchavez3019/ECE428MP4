def maple_executable(num_partitions, output_file_prefix, temp_directory, additional_arguments = None):
    # read all the words from file and generate key-value pairs:
    # (1, (detection, sum of that detection))
    key_files = []

    input_path_filename = '/home/jorgejc2/MPs/ece428mp4/partitions/partition_0.csv'

    read_f = open(input_path_filename, "r")

    output_filename = output_file_prefix + '_1' + '.txt'
    key_files.append(output_filename)
    output_filepath = temp_directory + output_filename

    output_file = open(output_filepath, 'w')

    for line in read_f:
        output_file.write(line)

    return key_files

if __name__ == "__main__":
    maple_executable(1,"maple2_test1_output", "")