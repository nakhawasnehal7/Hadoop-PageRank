package edu.stevens.cs549.hadoop.pagerank;

import java.io.*;

import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.io.*;

public class DiffRed1 extends Reducer<Text, Text, Text, Text> {

	public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
		double[] ranks = new double[2];
		/* 
		 * TODO: The list of values should contain two ranks.  Compute and output their difference.
		 */
		int count = 0;
		for (Text value : values) {
			if (count < 2) {
				ranks[count] = Double.parseDouble(value.toString());
			}
			count++;
		}
		if (count != 2) {
			// Node present in only one of the two iterations: nothing to compare.
			return;
		}
		double diff = Math.abs(ranks[0] - ranks[1]);
		context.write(key, new Text(Double.toString(diff)));
	}
}
