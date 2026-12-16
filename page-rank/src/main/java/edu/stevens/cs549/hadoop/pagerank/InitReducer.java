package edu.stevens.cs549.hadoop.pagerank;

import java.io.*;

import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.io.*;

public class InitReducer extends Reducer<Text, Text, Text, Text> {

	public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
		/* 
		 * TODO: Output key: node+rank, value: adjacency list
		 */
		StringBuilder adj = new StringBuilder();
		for (Text value : values) {
			String s = value.toString().trim();
			if (s.isEmpty()) {
				continue;
			}
			if (adj.length() > 0) {
				adj.append(' ');
			}
			adj.append(s);
		}
		context.write(new Text(key.toString() + ";" + 1.0), new Text(adj.toString()));

	}
}
