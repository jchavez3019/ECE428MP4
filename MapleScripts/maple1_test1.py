from collections import defaultdict

def maple_executable(num_partitions, output_file_prefix, temp_directory, additional_arguments = None):
    # read all the words from file and generate key-value pairs:
    # (detection_, 1)
    # type information is the first item in additional_arguments
    key_files = []
    detection_dict = {}

    input_path_filename = '/home/jorgejc2/MPs/ece428mp4/partitions/partition_0.csv'

    read_f = open(input_path_filename, "r")
    type_x = additional_arguments[0]

    debug_dict = defaultdict(int)

    for line in read_f:
        interconne_field = line.split(',')[10]
        if interconne_field != type_x:
            continue
        
        detection_field = line.split(',')[9]
        debug_dict[detection_field] += 1
        # replace / with _ so that it will go to the right path
        if '/' in detection_field:
            detection_field = detection_field.replace('/', '_')

        if detection_field == "":
            continue
        if detection_field not in detection_dict:
            new_file_name = temp_directory + output_file_prefix + '_' + detection_field + '.txt'
            new_file = open(new_file_name, "w")
            detection_dict[detection_field] = new_file
            key_files.append(new_file_name)

        write_f = detection_dict[detection_field]
        write_f.write('1\n')

    read_f.close()

    for v in detection_dict.values():
        v.close()

    print("DEBUG_DICT: {}".format(debug_dict))

    return key_files

if __name__ == "__main__":
    a = ['None']
    maple_executable(1,"test1_output", "", a)