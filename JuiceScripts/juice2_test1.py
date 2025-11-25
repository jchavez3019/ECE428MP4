def juice_executable(prefix_path, keys, temp_filename, additional_arguments = None):
    # read all intermediate files and write the output to the temp_filename
    # (key, (sum_of_this_key/total_sum))
    output = open(temp_filename, "w")
    word_dict = {}

    read_file_name = prefix_path + keys[0] + '.txt'
    read_f = open(read_file_name, "r")

    total_sum = 0

    for line in read_f:
        word = line.split(' ')[0]
        count = int(line.split(' ')[1])

        if word not in word_dict:
            word_dict[word] = 0

        word_dict[word] += count
        total_sum += count

    # output to results
    for word, count in word_dict.items():
        output.write(word + ' ' + str(100*float(count)/float(total_sum)) + '%\n')

    # close read and write files
    read_f.close()
    output.close()

if __name__ == "__main__":
    prefix_path = "../MapleScripts/maple2_test1_output_"
    keys = ["1"]
    juice_executable(prefix_path, keys, "juice2_test1_output.txt")