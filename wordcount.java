//Package declaration: Groups related classes together
package wordcaountdemo;

//Import Java IO classes for input-output operations
import java.io.IOException;

//Hadoop configuration and file system path classes
import org.apache.hadoop.conf.Configuration;  // For Hadoop configuration settings
import org.apache.hadoop.fs.Path;            // To define file paths in HDFS

//Hadoop's data types
import org.apache.hadoop.io.IntWritable;     // Writable integer (Hadoop uses its own data types)
import org.apache.hadoop.io.LongWritable;    // Writable long (used for input line offset)
import org.apache.hadoop.io.Text;            // Writable text (used for string words)

//Hadoop MapReduce core classes
import org.apache.hadoop.mapreduce.Job;      // Represents a MapReduce job configuration
import org.apache.hadoop.mapreduce.Mapper;   // Base class for writing Mapper logic
import org.apache.hadoop.mapreduce.Reducer;  // Base class for writing Reducer logic

//Hadoop input-output format classes
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;   // Reads input files
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat; // Writes output files

//Main class: public so Hadoop can access it
public class wordcountdemo {

 // Mapper class: processes each input line, emits (word, 1)
 public static class TokenizerMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
     // Create constant writable integer with value 1 to represent count
     private final static IntWritable one = new IntWritable(1);

     // Reusable Hadoop Text object to avoid creating many objects
     private Text word = new Text();

     // 'map' method: called once per input line
     public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
         // Convert input Text line to Java String and split into words using regex for spaces
         String[] words = value.toString().split(" ");

         // Loop through all words
         for (String w : words) {
             word.set(w);                 // Set the word value into Hadoop Text object
             context.write(word, one);   // Emit (word, 1)
         }
     }
 }

 // Reducer class: gets a word and list of counts, adds them
 public static class IntSumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
     public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
         int sum = 0;  // Initialize sum

         // Loop over all the values for the current word
         for (IntWritable v : values) {
             sum += v.get();  // Get int from IntWritable and add
         }

         // Emit the word and its final count
         context.write(key, new IntWritable(sum));
     }
 }

 // Main function: sets up and runs the Hadoop job
 public static void main(String[] args) throws Exception {
     Configuration conf = new Configuration();  // Create Hadoop configuration object

     // Define a new MapReduce job with a name
     Job job = Job.getInstance(conf, "word count");

     job.setJarByClass(wordcountdemo.class);            // Use this class's jar
     job.setMapperClass(TokenizerMapper.class);     // Set custom Mapper class
     job.setCombinerClass(IntSumReducer.class);     // Optional: use Reducer also as Combiner
     job.setReducerClass(IntSumReducer.class);      // Set Reducer class

     job.setOutputKeyClass(Text.class);             // Output key (word) type
     job.setOutputValueClass(IntWritable.class);    // Output value (count) type

     // Set input and output paths from command-line arguments
     FileInputFormat.addInputPath(job, new Path(args[0]));   // args[0] = input path
     FileOutputFormat.setOutputPath(job, new Path(args[1])); // args[1] = output path

     // Submit job to cluster and wait for completion
     System.exit(job.waitForCompletion(true) ? 0 : 1);
 }
}

