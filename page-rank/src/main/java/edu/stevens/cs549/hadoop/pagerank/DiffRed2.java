package edu.stevens.cs549.hadoop.pagerank;

import java.io.*;

import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.io.*;

public class DiffRed2 extends Reducer<Text, Text, Text, Text> {

	public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
		double diff_max = 0.0; // sets diff_max to a default value
		/* 
		 * TODO: Compute and emit the maximum of the differences
		 */
		for (Text value : values) {
			double diff = Double.parseDouble(value.toString());
			if (diff > diff_max) {
				diff_max = diff;
			}
		}
		// PageRankDriver.readDiffResult parses the first line of the output as a bare
		// number, so write the value only (a null key makes TextOutputFormat omit the key).
		context.write(null, new Text(Double.toString(diff_max)));
	}
}
