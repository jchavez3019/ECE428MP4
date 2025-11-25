def maple_executable(num_partitions, output_file_prefix, additional_arguments = None):
    # read all the words from file and generate key-value pairs:
    # (word, 1)
    key_files = []
    word_dict = {}

    input_path_filename = '/home/jorgejc2/MPs/ece428mp4/partitions/partition_0.csv'
    
    read_f = open(input_path_filename, "r")

    for line in read_f:
        for word in line.split():
            if word not in word_dict:
            # create a new file with prefix for this new word    
                new_file_name = output_file_prefix + '_' + word + '.txt' # i.e. output_file_prefix = "/home/file_prefix"
                new_file = open(new_file_name, "w")
                word_dict[word] = new_file
                key_files.append(new_file_name)

            write_f = word_dict[word]
            write_f.write('1\n')
    
    # close all the files
    read_f.close()
    for v in word_dict.values():
        v.close()

    return key_files
