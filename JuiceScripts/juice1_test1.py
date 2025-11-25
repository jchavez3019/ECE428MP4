def juice_executable(prefix_path, keys, temp_filename, additional_arguments = None):
    # read all intermediate files and write the output to the temp_filename
    # output(type of detection, sum)
    
    output = open(temp_filename, "w")

    # read each file
    for i in range(len(keys)):
        filename = prefix_path + keys[i] + '.txt' # i.e. prefixpath = '/home/sdfs_prefix_'
        each_key_file = open(filename, "r")

        temp_num = 0
        for line in each_key_file:
            temp_num += 1

        output.write(keys[i] + ' ' + str(temp_num) + '\n')

        each_key_file.close()

    # close the output file
    output.close()

if __name__ == "__main__":
    prefix_path = "../MapleScripts/test1_output_"
    keys = ["Loop", "Loop_Video", "None", "Video"]
    juice_executable(prefix_path, keys, "test1_juice1_output.txt")