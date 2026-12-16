package edu.stevens.cs549.hadoop.pagerank;

import java.io.*;
import java.util.*;

import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.io.*;

public class IterReducer extends Reducer<Text, Text, Text, Text> {
	
	public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
		/* 
		 * TODO: emit key:node+rank, value: adjacency list
		 * Use PageRank algorithm to compute rank from weights contributed by incoming edges.
		 * Remember that one of the values will be marked as the adjacency list for the node.
		 */
		double d = PageRankDriver.DECAY; // Decay factor
		double rank = 0.0; // stores the decay factor in a variable rank

		String adj = ""; // adjacency list for this node (empty if it has no out-links)

		for (Text value : values) {
			String s = value.toString();
			if (s.startsWith(IterMapper.ADJ_MARKER)) {
				adj = s.substring(IterMapper.ADJ_MARKER.length());
			} else {
				rank += Double.parseDouble(s);
			}
		}

		double ranks = (1.0 - d) + d * rank;
		context.write(new Text(key.toString() + ";" + ranks), new Text(adj));

	}
}
