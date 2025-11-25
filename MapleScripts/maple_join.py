import csv
import os
import random
import sys

def maple_executable(num_partitions, output_file_prefix, temp_directory, additional_arguments = None):
    # read from the two input files and deal with 'join' function
    # sample data_field_info: [(0, "field1, field2,,,"), (1, "field1, field2,,,")]
    # sample additional_arguments: field1(from data1) = field2(from data2)
    # for each data it reads, it will generate key-value pair:(field1/field2, whole line)

    key_files = []

    # field set
    field_dict1 = set()
    field_dict2 = set()

    # field -> file_descriptor
    field1_files = {}
    field2_files = {}

    input_path_filename1 = '/home/jorgejc2/MPs/ece428mp4/partitions/partition_0.csv'
    input_path_filename2 = '/home/jorgejc2/MPs/ece428mp4/partitions/partition_1.csv'

    garbage_directory = '/home/jorgejc2/MPs/ece428mp4/_gargabe_/'
    cmd = f"mkdir -p {garbage_directory}"
    os.system(cmd)
 
    readfile1 = open(input_path_filename1, "r")
    readfile2 = open(input_path_filename2, "r")

    # get the fields need to join; field names should not have spaces
    temp = additional_arguments[1].split('==')
    field1 = temp[0].replace(' ','')
    field2 = temp[1].replace(' ','')

    field1_index = additional_arguments[0][0][1].split(',').index(field1)
    field2_index = additional_arguments[0][1][1].split(',').index(field2)

    print(f"temp {temp}, field1 {field1}, field2 {field2}, field1_index {field1_index}, field2_index {field2_index}")

    # try:
    for line in readfile1:
        temp_field = line.split(',')[field1_index]
        if temp_field == "":
            continue

        if temp_field not in field_dict1:
            field_dict1.add(temp_field)

        # check if is deleted from field_file dict
        if temp_field not in field1_files.keys():
            # readd to field_files
            # random close one file
            if len(field1_files.keys()) == 60:
                random_key = random.choice(list(field1_files.keys()))
                to_close_file = field1_files[random_key]
                to_close_file.close()
                field1_files.pop(random_key)

            new_file_name = garbage_directory + output_file_prefix + '_' + temp_field + 'temp1.txt'
            new_file = open(new_file_name, "a+")
            field1_files[temp_field] = new_file

        write_f = field1_files[temp_field]
        write_f.write('1,' + line)
    # except Exception as e:
    #     exc_type, exc_obj, exc_tb = sys.exc_info()
    #     fname = os.path.split(exc_tb.tb_frame.f_code.co_filename)[1]
    #     print(exc_type, fname, exc_tb.tb_lineno)
    #     print(f"error writing temp field {temp_field}, field_dict {field_dict1}")

    for line in readfile2:
        temp_field = line.split(',')[field2_index]
        if temp_field == "":
            continue

        if temp_field not in field_dict2:
            field_dict2.add(temp_field)

        # check if is deleted from field_file dict
        if temp_field not in field2_files.keys():
            # readd to field_files
            # random close one file
            if len(field2_files.keys()) == 60:
                random_key = random.choice(list(field2_files.keys()))
                to_close_file = field2_files[random_key]
                to_close_file.close()
                field2_files.pop(random_key)

            new_file_name = garbage_directory + output_file_prefix + '_' + temp_field + 'temp2.txt'
            new_file = open(new_file_name, "a+")
            field2_files[temp_field] = new_file

        write_f = field2_files[temp_field]
        write_f.write('2,' + line)
    
    # close all the files
    readfile1.close()
    readfile2.close()
    for v in field1_files.values():
        v.close()
    for v in field2_files.values():
        v.close()

    # combine temp files with same key tooutput_file_prefixgether
    intersection_keys = field_dict1.intersection(field_dict2)
    print(f"Size of intersection: {len(intersection_keys)}")

    for key1 in intersection_keys:
        temp_filename1 = garbage_directory + output_file_prefix + '_' + key1 + 'temp1.txt'
        temp_filename2 = garbage_directory + output_file_prefix + '_' + key1 + 'temp2.txt'
        out_filename = temp_directory + output_file_prefix + '_' + key1 + '.txt'

        cmd = f"cat {temp_filename1} {temp_filename2} > {out_filename}"
        os.system(cmd)

        key_files.append(out_filename)

    # delete all the tempfiles
    cmd = f"rm -rf {garbage_directory}{output_file_prefix}"
    os.system(cmd)
    return key_files

if __name__ == "__main__":
    prefix = input("Please enter the prefix: ")
    temp_dir = input("Please enter the temp directory where the keys are located: ")
    equality = input("Please enter expression for columns to match i.e.'OBJECTID==FACILITYID': ")
    if temp_dir[-1] != '/':
        temp_dir = ''.join([temp_dir, '/'])
    a = []
    # a.append([(0,"X,Y,OBJECTID,Intersecti,UPS,Coord_Type,CNTRL_Seri,CNTRL_Mode,Number_of_,Detection_,Interconne,Percent_St,Year_Timed,LED_Status,CNTRL_Vers,Cabinet_Ty,CNTRL_Note,Install_Da,Black_Hard,Year_Paint,Countdown_,All_Red_Fl,Condition,ConditionDate,InstallDate,WarrantyDate,LegacyID,FACILITYID,Ownership,OwnershipPercent,LED_Installed_Year,Controller_ID,Notes,RepairYear,FieldVerifiedDate"), (1,"X,Y,OBJECTID,Intersecti,UPS,Coord_Type,CNTRL_Seri,CNTRL_Mode,Number_of_,Detection_,Interconne,Percent_St,Year_Timed,LED_Status,CNTRL_Vers,Cabinet_Ty,CNTRL_Note,Install_Da,Black_Hard,Year_Paint,Countdown_,All_Red_Fl,Condition,ConditionDate,InstallDate,WarrantyDate,LegacyID,FACILITYID,Ownership,OwnershipPercent,LED_Installed_Year,Controller_ID,Notes,RepairYear,FieldVerifiedDate")])
    a.append([(0,'FromNodeId,ToNodeId'), (1,'FromNodeId,ToNodeId')])
    a.append(equality)
    print("Using prefix: {}".format(prefix))
    print("Using temp dir: {}".format(temp_dir))
    maple_executable(2,prefix, temp_dir, a)

    # # field -> file_pointer
    # outputfile_dict1 = {}
    # outputfile_dict2 = {}
    
    # # create /append to file
    # reader1 = csv.DictReader(readfile1)
    # reader2 = csv.DictReader(readfile2)
    
    # for row in reader1:
    #     if row[field1] not in field_dict1:
    #         # create a new file with the prefix for this field
    #         new_file_name = temp_directory + output_file_prefix + '_' + row[field1] + 'temp1.txt'
    #         new_file = open(new_file_name, "W")

    #         writer = csv.DictWriter(new_file, fieldnames = ["data_id"] + reader1.fieldnames)

    #         field_dict1[row[field1]] = writer
    #         outputfile_dict1[row[field1]] = new_file
        
    #     write_f = field_dict1[row[field1]]
    #     new_dict = {"data_id":0}
    #     new_dict.update(row)
    #     write_f.writerow(new_dict)

    # for row in reader2:
    #     if row[field2] not in field_dict2:
    #         # create a new file with the prefix for this field
    #         new_file_name = output_file_prefix + '_' + row[field2] + 'temp2.txt'
    #         new_file = open(new_file_name, "W")

    #         writer = csv.DictWriter(new_file, fieldnames = ["data_id"] + reader2.fieldnames)

    #         field_dict2[row[field2]] = writer
    #         outputfile_dict2[row[field2]] = new_file
        
    #     write_f = field_dict2[row[field1]]
    #     new_dict = {"data_id":1}
    #     new_dict.update(row)
    #     write_f.writerow(new_dict) 