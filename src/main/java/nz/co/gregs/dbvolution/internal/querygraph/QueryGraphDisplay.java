/*
 * Copyright 2026 Gregory Graham.
 *
 * Commercial licenses are available, please contact info@gregs.co.nz for details.
 * 
 * This work is licensed under the Creative Commons Attribution-NonCommercial-ShareAlike 4.0 International License. 
 * To view a copy of this license, visit http://creativecommons.org/licenses/by-nc-sa/4.0/ 
 * or send a letter to Creative Commons, PO Box 1866, Mountain View, CA 94042, USA.
 * 
 * You are free to:
 *     Share - copy and redistribute the material in any medium or format
 *     Adapt - remix, transform, and build upon the material
 * 
 *     The licensor cannot revoke these freedoms as long as you follow the license terms.               
 *     Under the following terms:
 *                 
 *         Attribution - 
 *             You must give appropriate credit, provide a link to the license, and indicate if changes were made. 
 *             You may do so in any reasonable manner, but not in any way that suggests the licensor endorses you or your use.
 *         NonCommercial - 
 *             You may not use the material for commercial purposes.
 *         ShareAlike - 
 *             If you remix, transform, or build upon the material, 
 *             you must distribute your contributions under the same license as the original.
 *         No additional restrictions - 
 *             You may not apply legal terms or technological measures that legally restrict others from doing anything the 
 *             license permits.
 * 
 * Check the Creative Commons website for any details, legalese, and updates.
 */
package nz.co.gregs.dbvolution.internal.querygraph;

import edu.uci.ics.jung.algorithms.layout.FRLayout;
import edu.uci.ics.jung.graph.Graph;
import edu.uci.ics.jung.visualization.RenderContext;
import edu.uci.ics.jung.visualization.VisualizationViewer;
import edu.uci.ics.jung.visualization.control.DefaultModalGraphMouse;
import edu.uci.ics.jung.visualization.control.ModalGraphMouse;
import edu.uci.ics.jung.visualization.decorators.ToStringLabeller;
import edu.uci.ics.jung.visualization.renderers.DefaultEdgeLabelRenderer;
import java.awt.Color;
import java.awt.Dimension;
import javax.swing.JFrame;
import nz.co.gregs.dbvolution.DBQuery;
import nz.co.gregs.dbvolution.expressions.DBExpression;

/**
 *
 * @author greg
 */
public class QueryGraphDisplay {
  
  private final DBQuery query;
  private QueryGraph queryGraph;
  private transient JFrame queryGraphFrame = null;

  public QueryGraphDisplay(DBQuery query) {
    this.query = query;
    initialiseQueryGraph();
  }

  /**
   * Show the Graph window of the current QueryGraph.
   *
   * <p>
   * A pictorial representation to help you with diagnosing the issues with queries and to visualize what is actually
   * being used by DBvolution.
   *
   * <p>
   * Internally DBvolution uses a graph to design the query that will be used. This graph is helpful for visualizing
   * the underlying query, more so than an SQL query dump. So this method will display the query graph of this query
   * at this time. The graph cannot be altered through the window but it can be moved to help show the parts of the
   * graph. You can manipulate the query graph by
   * {@link DBQuery#add(nz.co.gregs.dbvolution.DBRow[])  adding tables}, {@link DBQuery#addCondition(nz.co.gregs.dbvolution.expressions.BooleanExpression) using expressions that connect tables},
   * or {@link DBRow#ignoreForeignKey(java.lang.Object) ignoring inappropriate foreign keys}.
   *
   */
  public void displayQueryGraph() {
    initialiseQueryGraph();
    Graph<QueryGraphNode, DBExpression> jungGraph = queryGraph.getJungGraph();
    FRLayout<QueryGraphNode, DBExpression> layout = new FRLayout<>(jungGraph);
    layout.setSize(new Dimension(550, 400));
    VisualizationViewer<QueryGraphNode, DBExpression> vv = new VisualizationViewer<>(layout);
    vv.setPreferredSize(new Dimension(600, 480));
    DefaultModalGraphMouse<QueryGraphNode, String> gm = new DefaultModalGraphMouse<>();
    gm.setMode(ModalGraphMouse.Mode.PICKING);
    vv.setGraphMouse(gm);
    RenderContext<QueryGraphNode, DBExpression> renderContext = vv.getRenderContext();
    renderContext.setEdgeLabelTransformer(new QueryGraphEdgeLabelTransformer(query));
    renderContext.setVertexLabelTransformer(new ToStringLabeller<>());
    renderContext.setEdgeLabelRenderer(new DefaultEdgeLabelRenderer(Color.BLUE, false));
    renderContext.setVertexFillPaintTransformer(new QueryGraphVertexFillPaintTransformer());
    renderContext.setEdgeStrokeTransformer(new QueryGraphEdgeStrokeTransformer(query));
    queryGraphFrame = new JFrame("DBQuery Graph");
    queryGraphFrame.setDefaultCloseOperation(JFrame.DISPOSE_ON_CLOSE);
    queryGraphFrame.setResizable(true);
    queryGraphFrame.getContentPane().add(vv);
    queryGraphFrame.pack();
    queryGraphFrame.setVisible(true);
  }

  private void initialiseQueryGraph() {
    if (queryGraph == null) {
      queryGraph = new QueryGraph(
              query.getQueryDetails().getRequiredQueryTables(), 
              query.getQueryDetails().getConditions()
      );
      queryGraph.addOptionalAndConnectToRelevant(
              query.getQueryDetails().getOptionalQueryTables(), 
              query.getQueryDetails().getConditions()
      );
    } else {
      queryGraph.clear();
      queryGraph.addAndConnectToRelevant(
              query.getQueryDetails().getRequiredQueryTables(), 
              query.getQueryDetails().getConditions()
      );
      queryGraph.addOptionalAndConnectToRelevant(
              query.getQueryDetails().getOptionalQueryTables(), 
              query.getQueryDetails().getConditions()
      );
    }
  }

  /**
   * Hides and disposes of the QueryGraph window.
   *
   * <p>
   * After calling {@link #displayQueryGraph() }, you should call this method to close the window automatically.
   *
   * <p>
   * If the window has closed already, this method has no effect.
   *
   */
  public void closeQueryGraph() {
    if (queryGraphFrame != null) {
      queryGraphFrame.setVisible(false);
      queryGraphFrame.dispose();
    }
  }
  
}
